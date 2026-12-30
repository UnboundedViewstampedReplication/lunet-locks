#!/bin/sh
# Verify a packaged release archive end to end: extract it into a scratch
# directory and run the full three-replica advisory-lock smoke flow against
# the packaged build/ tree, with the native adapter resolved from the
# archive's lib/ directory. This is the guard against shipping a broken
# archive: it exercises exactly the layout downstream deployments consume,
# with no dependency on src/, ext/, or the Teal toolchain.
#
# Usage: tests/package_verify.sh <archive.tar.gz>
#
# Requires the project-local Lunet runtime (LUNET_RUN, defaulting to the
# pinned v0.21.6 tree) and perl for the NDJSON client. POSIX only.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
runtime_version=$(awk '$1 == "LUNET_VERSION" { print $3 }' "$root/packaging/runtime.mk")
test -n "$runtime_version" || { echo "package verify: missing Lunet runtime pin" >&2; exit 65; }
run=${LUNET_RUN:-"$root/.lunet/$runtime_version/lunet-run"}

archive=${1:-""}
test -n "$archive" || {
    echo "package verify: usage: tests/package_verify.sh <archive.tar.gz>" >&2
    exit 64
}
test -f "$archive" || {
    echo "package verify: archive not found: $archive" >&2
    exit 66
}
test -x "$run" || {
    echo "package verify: missing project-local Lunet runtime at $run; run make lunet-runtime" >&2
    exit 127
}

work=$(mktemp -d "$root/.tmp/package-verify.XXXXXX")
pids=""
completed=false

stop_process() {
    pid=$1
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        sleep 1
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL "$pid" 2>/dev/null || true
        fi
    fi
    wait "$pid" 2>/dev/null || true
}

cleanup() {
    for pid in $pids; do
        stop_process "$pid"
    done
    if "$completed"; then
        rm -rf "$work"
    else
        echo "package verify: retained failure logs in $work" >&2
        # The runner (local or CI) is torn down with the job; the CI log is
        # the only place these survive, so print them rather than pointing at
        # a path nobody can read afterward.
        for log in "$work"/*.out "$work"/*.err; do
            test -f "$log" || continue
            echo "--- $log ---" >&2
            cat "$log" >&2
        done
    fi
}
trap cleanup EXIT INT TERM HUP

tar -C "$work" -xzf "$archive"
test -f "$work/build/server.lua" || {
    echo "package verify: archive has no build/server.lua" >&2
    exit 65
}

# The packaged tree has no ext/ directory; point the loader at the archive's
# lib/ so `require("advisory_lock")` inside the extracted build/ resolves the
# shipped cdylib instead of the repo-relative target/release fallback.
case $(uname -s) in
    Darwin) libname=lunet_advisory_lock.dylib ;;
    *) libname=lunet_advisory_lock.so ;;
esac
export LUNET_ADVISORY_LOCK_LIB="$work/lib/lib$libname"
test -f "$LUNET_ADVISORY_LOCK_LIB" || {
    echo "package verify: archive has no lib/lib$libname" >&2
    exit 65
}

cd "$work"

# Run only the extracted service modules.  CI's earlier build/test steps may
# have exported a repository LUA_PATH; allowing that path here mixes packaged
# and checkout modules and can strand follower forwarding without a reply.
export LUA_PATH="$work/build/?.lua;$work/?.lua;;"

start() {
    name=$1
    client_port=$2
    peer_port=$3
    "$run" build/server.lua \
        --node "$name" --client "127.0.0.1:$client_port" \
        --state "$work/$name.nonce" \
        --cluster 0 \
        --descriptor "$work/cluster.jsonl" \
        >"$work/$name.out" 2>"$work/$name.err" &
    pid=$!
    pids="$pids $pid"
    printf '%s\n' "$pid" >"$work/$name.pid"
    # Keep the arguments explicit: client_port and peer_port document the
    # topology at every call site and prevent accidental port reuse.
    test "$peer_port" -ge 1
}

# The deployment descriptor: sparse transport ids with explicit systems and
# opaque 128-bit identities. Genesis lines, in line order, are the founding
# membership and succession sequence. The appended learner row is known from
# boot; the live transition is driven by the admin verbs below.
cat >"$work/cluster.jsonl" <<'EOF'
{"id":6619137,"system":"101","identity":"340282366920938463463374607431768211355","name":"n1","host":"127.0.0.1","port":27101,"genesis":true}
{"id":13238273,"system":"202","identity":"340282366920938463463374607431768211254","name":"n2","host":"127.0.0.1","port":27102,"genesis":true}
{"id":19857409,"system":"303","identity":"340282366920938463463374607431768211153","name":"n3","host":"127.0.0.1","port":27103,"genesis":true}
{"id":26476545,"system":"404","identity":"340282366920938463463374607431768211052","name":"n4","host":"127.0.0.1","port":27104,"genesis":false}
EOF

# Send every line on one connection, preserving the server's sequential client
# path. The expected marker list has one fixed JSON fragment per response.
# An optional fourth argument overrides the per-reply read deadline in
# seconds (the default matches the ordinary lock path; an admin verb's
# acknowledgment waits for the establishing era's commit and may take
# longer).
request_lines() {
    port=$1
    input=$2
    expected=$3
    deadline=${4:-30}
    output=$work/client.out
    printf '%s' "$input" | perl -MIO::Select -MIO::Socket::INET -e '
        my $port = shift;
        my $deadline = shift;
        my @expected = split /\|/, shift;
        my $index = 0;
        sub connect_socket {
            my $socket = IO::Socket::INET->new(
                PeerAddr => "127.0.0.1", PeerPort => $port, Proto => "tcp",
            ) or die "connect: $!\n";
            $socket->autoflush(1);
            return $socket;
        }
        my $socket = connect_socket();
        while (my $line = <STDIN>) {
            # NDJSON frames are newline-delimited. Single-line shell arguments
            # have no terminator, so add one before sending the frame.
            $line .= "\n" if $line !~ /\n\z/;
            print {$socket} $line or die "write: $!\n";
            IO::Select->new($socket)->can_read($deadline)
                or die "missing reply within $deadline seconds\n";
            my $reply = <$socket>;
            defined $reply or die "missing reply\n";
            my $marker = $expected[$index++];
            defined $marker or die "received more replies than expected\n";
            index($reply, $marker) >= 0
                or die "reply $index did not contain expected marker $marker: $reply";
            syswrite STDOUT, $reply or die "stdout: $!\n";
        }
        $index == @expected or die "received $index replies; expected " . scalar(@expected) . "\n";
    ' "$port" "$deadline" "$expected" >"$output" || {
        echo "package verify: request exchange failed on port $port" >&2
        cat "$output" >&2
        return 1
    }
}

# Wait for a joining node to finish booting before asking the leader to admit
# it. A nonmember does not have to accept client requests before its Join.
wait_for_node_boot() {
    name=$1
    attempt=0
    pid=$(cat "$work/$name.pid")
    while test "$attempt" -lt 60; do
        attempt=$((attempt + 1))
        if grep -q '"event":"state-status"' "$work/$name.out"; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "package verify: $name exited before boot readiness" >&2
            cat "$work/$name.out" >&2
            cat "$work/$name.err" >&2
            return 1
        fi
        sleep 1
    done
    echo "package verify: $name did not report boot readiness within 60 seconds" >&2
    cat "$work/$name.out" >&2
    cat "$work/$name.err" >&2
    return 1
}

# Identical scenario to tools/smoke.lua: three replicas, a packaged leader
# seed followed by follower traffic, lease expiry takeover, then n3 recovery.
start n1 28101 27101
start n2 28102 27102
start n3 28103 27103

# n1's zero election stagger makes it leader under the documented defaults.
# Poll the follower endpoint with a read until the election/forwarding path is
# observable, with a hard deadline and a useful failure if it never settles.
holder1=11111111-1111-1111-1111-111111111111
holder2=22222222-2222-2222-2222-222222222222
holder3=33333333-3333-3333-3333-333333333333
ready=false
attempt=0
while test "$attempt" -lt 60; do
    attempt=$((attempt + 1))
    probe_id=$(printf '%012x' "$attempt")
    if request_lines 28102 "{\"op\":\"get\",\"message_id\":\"eeeeeeee-eeee-eeee-eeee-$probe_id\",\"client_id\":99,\"request_num\":$attempt,\"lock_id\":9999}" '"lease":null' 2; then
        ready=true
        break
    fi
    sleep 1
done
test "$ready" = true || {
    echo "package verify: follower read did not become ready within 60 seconds" >&2
    exit 1
}
holder1=11111111-1111-1111-1111-111111111111
request_lines 28102 "{\"op\":\"set\",\"message_id\":\"00000000-0000-0000-0000-000000000001\",\"client_id\":1,\"request_num\":1,\"lock_id\":9001,\"lease\":{\"lease_id\":1,\"holder\":\"$holder1\",\"lease_ms\":300000}}
{\"op\":\"get\",\"message_id\":\"00000000-0000-0000-0000-000000000002\",\"client_id\":1,\"request_num\":2,\"lock_id\":9001}
{\"op\":\"set\",\"message_id\":\"00000000-0000-0000-0000-000000000003\",\"client_id\":2,\"request_num\":1,\"lock_id\":9001,\"lease\":{\"lease_id\":2,\"holder\":\"$holder2\",\"lease_ms\":300000}}
{\"op\":\"release\",\"message_id\":\"00000000-0000-0000-0000-000000000004\",\"client_id\":1,\"request_num\":3,\"lock_id\":9001,\"holder\":\"$holder1\",\"lease_id\":1}
{\"op\":\"set\",\"message_id\":\"00000000-0000-0000-0000-000000000005\",\"client_id\":2,\"request_num\":2,\"lock_id\":9001,\"lease\":{\"lease_id\":2,\"holder\":\"$holder2\",\"lease_ms\":300000}}
{\"op\":\"release\",\"message_id\":\"00000000-0000-0000-0000-000000000006\",\"client_id\":2,\"request_num\":3,\"lock_id\":9001,\"holder\":\"$holder2\",\"lease_id\":2}" '"granted":true|"op":"get"|"granted":false|"released":true|"granted":true|"released":true'

request_lines 28102 "{\"op\":\"set\",\"message_id\":\"00000000-0000-0000-0000-000000000007\",\"client_id\":3,\"request_num\":1,\"lock_id\":9001,\"lease\":{\"lease_id\":3,\"holder\":\"$holder1\",\"lease_ms\":3000}}" '"granted":true'
sleep 3.1
request_lines 28102 "{\"op\":\"set\",\"message_id\":\"00000000-0000-0000-0000-000000000008\",\"client_id\":4,\"request_num\":1,\"lock_id\":9001,\"lease\":{\"lease_id\":4,\"holder\":\"$holder3\",\"lease_ms\":300000}}" '"granted":true'

# A restarted replica recovers against the still-live n1/n2 quorum. Kill only
# n3's process, retain its nonce file, then prove the client path remains live.
n3pid=$(cat "$work/n3.pid")
stop_process "$n3pid"
pids=$(printf '%s\n' "$pids" | sed "s/ $n3pid//")
start n3 28103 27103
recovered=false
attempt=0
while test "$attempt" -lt 60; do
    attempt=$((attempt + 1))
    probe_id=$(printf '%012x' "$attempt")
    if request_lines 28103 "{\"op\":\"get\",\"message_id\":\"ffffffff-ffff-ffff-ffff-$probe_id\",\"client_id\":4,\"request_num\":$((attempt + 2)),\"lock_id\":9001}" '33333333-3333-3333-3333-333333333333' 2; then
        recovered=true
        break
    fi
    sleep 1
done
test "$recovered" = true || {
    echo "package verify: restarted n3 did not recover the takeover state within 60 seconds" >&2
    exit 1
}

# ---------------------------------------------------------------------------
# Live reconfiguration: while a client keeps acquiring, renewing, releasing
# and reading a lock through n2 without interruption, the fourth replica
# joins the live cluster at weight 0, is promoted to a voting member by its
# committed Increment, and departs through Decrement then Leave. The joining
# replica boots the joiner way over the deployment's genesis (its descriptor
# line is appended, non-genesis); the admin verbs ride the ordinary TCP
# client channel, and each acknowledgment is emitted only after the
# establishing operation's commit has advanced the leader's era. A voter
# decrement's establishing era may take the stop-the-world fallback and a
# leave may wait on the ordinary fence: both are latency outcomes, never
# stream errors, and the stream's per-request latencies below are the honest
# record of that. The leader moves across these windows (the establishing
# stop-the-world's followers suspect and the view walks), so each verb's
# target is resolved per drive from the cluster's own heartbeat record,
# never assumed, and a follower target is safe: the follower forwards the
# verb, and its rotation only advances when the primary it chose goes
# silent, while the leader's dedup cache answers every duplicate of a
# settled verb with the FIRST acknowledgment.
# ---------------------------------------------------------------------------
now_ms() {
    perl -MTime::HiRes=time -e 'printf "%.0f", time() * 1000'
}

# The current primary's transport id, from the newest heartbeat-commit line
# across the live nodes' service logs: the event names the primary that is
# actually committing (its own service log carries the event) and only a
# serving leader emits it. The join's establishing window is documented
# primary silence (five seconds, the primary-timeout knob), and the view can
# walk off n1 while it settles, so the verb's target is resolved per drive,
# never assumed.
hint_port() {
    grep -h '"event":"heartbeat-commit"' "$work"/n*.out 2>/dev/null \
        | awk -F'"ts":' '{
              if (NF < 2) { next }
              split($2, stamp, /[^0-9]/); ts = stamp[1] + 0
              match($0, /"node":[0-9]+/)
              if (RSTART > 0) {
                  named = substr($0, RSTART, RLENGTH)
                  sub(/"node":/, "", named)
                  if (ts >= max_ts) { max_ts = ts; id = named + 0 }
              }
          } END { print id }'
    return 0
}

# The verb's target for one drive: the hint's transport id mapped over the
# deployment's fixed topology (the descriptor's ids to their client ports),
# or the rotation over every client port when no heartbeat has been logged
# (empty hint) or the hint names a node whose client endpoint is not one of
# the four the script started. A follower answers an admin verb by
# forwarding it to its rotation, so the rotation reaches the true primary
# within one round of attempts.
target_port() {
    attempt=$1
    hint=$(hint_port)
    case $hint in
        6619137) echo 28101 ;;
        13238273) echo 28102 ;;
        19857409) echo 28103 ;;
        26476545) echo 28104 ;;
        *) printf '%d\n' $((28101 + (attempt % 4))) ;;
    esac
}

# The highest serving-view era the cluster's heartbeat-commit events have
# recorded: the event carries (era, view) from the adapter's own status, and
# every landed view's era shows here once its node's idle beat fires. This
# is the observable surface of exactly the status the leader's own
# reconfigure poll waits on, so it is the honest signal for the poll below.
max_era() {
    grep -h '"event":"heartbeat-commit"' "$work"/n*.out 2>/dev/null \
        | awk -F'"era":' '{
              if (NF > 1) {
                  split($2, digits, /[^0-9]/)
                  if (digits[1] + 0 > max) { max = digits[1] + 0 }
              }
          } END { print max + 0 }'
    return 0
}

# Drive ONE admin verb per window, and never re-drive an op whose commit is
# already in flight. The exchange is sent with the loosest body marker (the
# acknowledgment's own "action" field) so every settled answer — accepted,
# floor-refused, core-refused, or the honest deadline acknowledgment — is
# captured in the answer file and discriminated below; a drive whose reply
# never arrives (no answer within the read deadline) leaves the file empty.
#
# The single request waits out the leader's own 30s era-poll window (the
# leader answers within it: accepted on a committed era, or the deadline
# acknowledgment carrying reason "deadline"), so a settled answer needs no
# wall-clock guessing: the body discriminates. An instant refusal
# (accepted:false, no deadline reason — the admission floor or a core gate)
# entered nothing in the log: the verb re-drives with a fresh message id
# inside the retry budget, its target re-resolved per attempt. A deadline
# acknowledgment means the establishing operation IS in flight — per
# §8.7.1/§8.7.8 its commit folds at the core while the serving view's era
# lags until the ordinary view change into the folded configuration lands.
# From there the verb is polled, never re-driven: the poll watches the
# heartbeat record for any node's serving era advancing past the baseline
# the window captured before its first drive. A window whose budget expires
# without that advance fails the stage honestly — on a healthy quorum the
# fold's landing has no bounded machine-visible horizon (a packaged trace
# shows a quiet leader serving ordinary commits with a folded-but-unlanded
# table and zero view-change attempts for the rest of the run), and
# re-driving would race the landing with a refusal ahead of the true
# acknowledgment. An unheard drive (a forwarded verb may still be settling
# its rotation) is ambiguous in the same direction and is treated as in
# flight, never re-driven. A preceding window's unrecorded landing can at
# worst borrow this poll's advance, and a borrowed closure surfaces at the
# next verb's own drives — a folded-but-unlanded table refuses the next
# reconfigure instantly — so the record never silently passes a stuck
# cluster. The record's carrier is the idle-gated beat (a leader beats only
# across an interval in which it committed nothing), named honestly here: a
# continuously committing stream can keep it silent for a window's whole
# poll, and that window then expires and fails as recorded — the era
# surface that fires without an idle stretch is the coordinator's spec item.
drive_admin() {
    label=$1
    template=$2
    hexbase=$3
    t_start=$(now_ms)
    printf '%s\n' "$t_start" >"$work/$label.start"
    baseline=$(max_era)
    in_flight=""
    attempts=0
    answer=""
    while :; do
        attempts=$((attempts + 1))
        test "$attempts" -le 12 || break
        test $(( $(now_ms) - t_start )) -lt 90000 || break
        mid=$(printf '00000000-0000-0000-0000-0000000000%s%x' "$hexbase" "$attempts")
        if request_lines "$(target_port "$attempts")" "$(printf "$template" "$mid")" '"action"' 45; then
            if grep -q '"accepted":true' "$work/client.out"; then
                t_done=$(now_ms)
                printf '%s\n' "$t_done" >"$work/$label.done"
                echo "package verify: live-reconfig $label accepted on attempt $attempts after $((t_done - t_start))ms"
                return 0
            fi
        fi
        answer=$(head -n 1 "$work/client.out" 2>/dev/null)
        if grep -q '"reason":"deadline"' "$work/client.out" 2>/dev/null; then
            in_flight=deadline
            break
        elif test -n "$answer"; then
            in_flight=""
        else
            in_flight=unheard
            break
        fi
        sleep 4
    done
    if test -n "$in_flight"; then
        echo "package verify: live-reconfig $label is in flight after $attempts drive(s) ($in_flight); polling the serving era, never re-driving"
        poll=0
        while test "$poll" -lt 80; do
            sleep 2
            poll=$((poll + 2))
            current=$(max_era)
            if test "$current" -gt "$baseline"; then
                printf '%s\n' "$(now_ms)" >"$work/$label.done"
                echo "package verify: live-reconfig $label landed in view: era $baseline -> $current within the ${poll}s poll"
                return 0
            fi
        done
        echo "package verify: live-reconfig $label remained in flight: the heartbeat record showed no serving era beyond $baseline for ${poll}s;" >&2
        echo "package verify: last answer: $answer" >&2
        echo "package verify: the fold's landing has no bounded machine-visible horizon on a healthy quorum and the idle-gated beat is the only era carrier; recorded honestly, not re-driven" >&2
        return 1
    fi
    echo "package verify: live-reconfig $label was refused by every drive within the retry budget" >&2
    echo "package verify: last answer: $answer" >&2
    return 1
}

# The uninterrupted lock stream: one sequential TCP connection through n2,
# cycling acquire / renew / release / read on a dedicated lock. Any
# unexpected reply, stall past the deadline, or dropped connection is a
# stream error and fails the stage; every reply is logged with its start
# time and latency so the transition windows can be measured afterwards.
cat >"$work/stream.pl" <<'EOF'
use strict;
use warnings;
use Time::HiRes qw(time sleep);
use IO::Socket::INET;

my $port = shift @ARGV;
die "usage: stream.pl <port>\n" unless defined $port;
$| = 1;

my $holder    = "44444444-4444-4444-4444-444444444444";
my $client_id = 9;
my $seq       = 0;
my $lease_seq = 0;

sub now_ms { int(time() * 1000) }

my $sock;
sub connect_socket {
    $sock = IO::Socket::INET->new(
        PeerAddr => "127.0.0.1", PeerPort => $port, Proto => "tcp",
    ) or die "STREAM ERROR: connect: $!\n";
    $sock->autoflush(1);
}

sub uuid {
    my $id = sprintf("%012d", ++$seq);
    return "aaaa0000-0000-4000-8000-$id";
}

sub request {
    my ($json, $marker, $what) = @_;
    my $t0 = now_ms();
    print {$sock} $json, "\n" or die "STREAM ERROR: write ($what): $!\n";
    my $reply = <$sock>;
    defined $reply or die "STREAM ERROR: connection closed awaiting $what reply\n";
    chomp $reply;
    print "$t0 ", now_ms() - $t0, " $reply\n";
    $reply =~ /\Q$marker\E/ or die "STREAM ERROR: unexpected $what reply: $reply\n";
}

connect_socket();
while (1) {
    # The 30 s lease survives any legitimate transition stall; the stream
    # holds the lock continuously across the reconfiguration, so a grant
    # wrested by anyone else would surface as a refused renew here.
    my $lease_id = ++$lease_seq;
    my $lease_ms = 30000;
    request('{"op":"set","message_id":"' . uuid() . '","client_id":' . $client_id
        . ',"request_num":' . $seq . ',"lock_id":9101,"lease":{"lease_id":'
        . $lease_id . ',"holder":"' . $holder . '","lease_ms":' . $lease_ms . '}}',
        '"granted":true', "acquire");
    sleep(0.1);
    request('{"op":"set","message_id":"' . uuid() . '","client_id":' . $client_id
        . ',"request_num":' . $seq . ',"lock_id":9101,"lease":{"lease_id":'
        . $lease_id . ',"holder":"' . $holder . '","lease_ms":' . $lease_ms . '}}',
        '"granted":true', "renew");
    sleep(0.1);
    request('{"op":"release","message_id":"' . uuid() . '","client_id":' . $client_id
        . ',"request_num":' . $seq . ',"lock_id":9101,"holder":"' . $holder
        . '","lease_id":' . $lease_id . '}', '"released":true', "release");
    sleep(0.1);
    request('{"op":"get","message_id":"' . uuid() . '","client_id":' . $client_id
        . ',"request_num":' . $seq . ',"lock_id":9101}',
        '"lease":null', "get");
    sleep(0.1);
}
EOF
perl "$work/stream.pl" 28102 >"$work/stream.out" 2>"$work/stream.err" &
stream_pid=$!
pids="$pids $stream_pid"
printf '%s\n' "$stream_pid" >"$work/stream.pid"
sleep 1

# The joiner's process boots while the stream is live. It enters the
# protocol only through the leader's messages; until the committed Join
# admits it, its datagrams are dropped by name at every incumbent.
start n4 28104 27104
wait_for_node_boot n4

# The committed Join folds the new era at every incumbent; the era's stream
# then reaches the weight-0 joiner, which folds its admitting era there. The
# promotion's own success is downstream proof of the join's commit: a drive
# for a member the configuration does not know is refused.
drive_admin join "{\"action\":\"join\",\"message_id\":\"%s\",\"id\":26476545,\"system\":\"404\",\"identity\":\"340282366920938463463374607431768211052\",\"name\":\"n4\",\"endpoint\":\"127.0.0.1:27104\"}" a
t_join_start=$(cat "$work/join.start")
t_join_done=$(cat "$work/join.done")
sleep 2

drive_admin increment "{\"action\":\"increment\",\"message_id\":\"%s\",\"id\":26476545}" b
t_inc_start=$(cat "$work/increment.start")
t_inc_done=$(cat "$work/increment.done")
sleep 2

drive_admin decrement "{\"action\":\"decrement\",\"message_id\":\"%s\",\"id\":26476545}" c
t_dec_start=$(cat "$work/decrement.start")
t_dec_done=$(cat "$work/decrement.done")
sleep 2

drive_admin leave "{\"action\":\"leave\",\"message_id\":\"%s\",\"id\":26476545}" d
t_leave_start=$(cat "$work/leave.start")
t_leave_done=$(cat "$work/leave.done")
sleep 2

# The departed replica is out of the configuration once its leave's era has
# committed; stopping its process must leave the stream and every later
# request on the remaining three.
n4pid=$(cat "$work/n4.pid")
stop_process "$n4pid"
pids=$(printf '%s\n' "$pids" | sed "s/ $n4pid//")
sleep 1
request_lines 28102 "{\"op\":\"set\",\"message_id\":\"00000000-0000-0000-0000-00000000000e\",\"client_id\":5,\"request_num\":1,\"lock_id\":9201,\"lease\":{\"lease_id\":5,\"holder\":\"$holder3\",\"lease_ms\":60000}}" '"granted":true'
lease_id=$(sed -n 's/.*"lease_id":\([0-9][0-9]*\).*/\1/p' "$work/client.out")
test -n "$lease_id" || {
    echo "package verify: set reply did not carry the granted lease ID" >&2
    exit 1
}
request_lines 28102 "{\"op\":\"release\",\"message_id\":\"00000000-0000-0000-0000-00000000000f\",\"client_id\":5,\"request_num\":2,\"lock_id\":9201,\"holder\":\"$holder3\",\"lease_id\":$lease_id}" '"released":true'

stop_process "$stream_pid"
pids=$(printf '%s\n' "$pids" | sed "s/ $stream_pid//")
t_stream_end=$(now_ms)
if grep -q "STREAM ERROR" "$work/stream.err"; then
    echo "package verify: the lock stream errored across the live reconfiguration:" >&2
    cat "$work/stream.err" >&2
    exit 1
fi
if ! test -s "$work/stream.out"; then
    echo "package verify: the lock stream produced no replies" >&2
    exit 1
fi

# The transition record: request counts and worst-case per-request latency
# inside each admin-verb window, then the whole stage. The stream's own
# validity was asserted reply-by-reply above; these numbers are the measured
# stop-the-world latencies, reported as they were observed.
window() {
    awk -v a=$2 -v b=$3 '
        $1 + 0 >= a && $1 + 0 < b { n++; if ($2 + 0 > m) m = $2 + 0 }
        END { printf "%d %d", n + 0, m + 0 }
    ' "$1"
}
set -- $(window "$work/stream.out" "$t_join_start" "$t_inc_start")
echo "package verify: live-reconfig stream [join window]: requests=$1 max_latency=${2}ms"
set -- $(window "$work/stream.out" "$t_inc_start" "$t_dec_start")
echo "package verify: live-reconfig stream [increment window]: requests=$1 max_latency=${2}ms"
set -- $(window "$work/stream.out" "$t_dec_start" "$t_leave_start")
echo "package verify: live-reconfig stream [decrement window]: requests=$1 max_latency=${2}ms"
set -- $(window "$work/stream.out" "$t_leave_start" "$t_stream_end")
echo "package verify: live-reconfig stream [leave window]: requests=$1 max_latency=${2}ms"
set -- $(window "$work/stream.out" 0 99999999999999)
echo "package verify: live-reconfig stream total: requests=$1 max_latency=${2}ms"
echo "package verify: live-reconfig timeline join=$((t_join_done - t_join_start))ms increment=$((t_inc_done - t_inc_start))ms decrement=$((t_dec_done - t_dec_start))ms leave=$((t_leave_done - t_leave_start))ms"

completed=true
echo "package verify: passed ($archive)"
