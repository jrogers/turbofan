#!/usr/bin/env bash
# The benchmark on AWS (#15): three nodes of examples/echo.rs on machines of their own, and the
# benchmark driving them from a fourth (BENCH_CLUSTER), all in one cluster placement group.
#   scripts/aws-bench.sh         # launch, build, run, fetch the tables, terminate
#   scripts/aws-bench.sh clean   # delete what an earlier run left, should one have died
# Needs the aws CLI logged in (aws login, or aws configure sso), jq, openssl and ssh. Builds HEAD as committed.
#
# Runs, each table into target/aws-bench/<run>/:
#   local          the in-process benchmark on the clients' machine, its files on the local NVMe
#   nvme           remote, the nodes' logs on their local NVMe, with --no-fsync
#   nvme-fsync     the same, synced (the default)
#   nvme-tls, nvme-tls-fsync   both again over TLS
#   ebs-fsync      synced, the logs on the root EBS volume (gp3): network storage
# Nodes and benchmark alike on jemalloc (LD_PRELOAD), as the guide's performance chapter says a
# service on Linux should be: glibc's malloc costs a third to half of the throughput.
#
# What it costs: four instances while it runs, ~$0.40/hour each for c6id.2xlarge on demand
# (check AWS's pricing), and a public IPv4 address each. Everything it makes is tagged
# turbofan-bench=<run> and deleted on any exit; should this machine stop first, each instance
# shuts itself down after MAX_MINUTES, which terminates it, and `clean` deletes the rest.
#
#   AWS_PROFILE  the aws CLI's profile, as for any aws command (AWS_PROFILE=development ...)
#   REGION       us-east-1           TYPE         c6id.2xlarge (needs local NVMe: a `d` type; x86 or Graviton)
#   AZ           a zone that offers TYPE, should one be out of capacity (us-east-1b)
#   BENCH_SECS   10                  MAX_MINUTES  180
#   RUNS         the runs above, or some of them, space-separated
#   RUSTFLAGS    the build's on the clients' machine. On Graviton by default -C target-feature=+lse,+crc,
#                its atomics and CRC instructions inline, not called (~8% more writes on c9gd);
#                on x86 none, which has both inline already. RUSTFLAGS= builds without.
#   NIC_COALESCE_OFF  1 (the default): every machine's NIC without interrupt moderation (ethtool -C, adaptive-rx
#                off, rx-usecs 0, tx-usecs 0; ENA's defaults are adaptive, 20 and 64 µs), its settings
#                before and after in nic.txt. On c9gd a query on its own goes from 130 µs to 71 µs. 0 leaves
#                the NIC's own.
#   PIN          1 (the default): on every machine the interrupts on CPU 0 (irqbalance stopped), and
#                the nodes and the benchmark on the other CPUs, away from them; 0 leaves both to the
#                kernel and irqbalance. "0 1": each run both ways, in turn.
#   BUSY_POLL    0 (the default): µs the kernel busy-polls the NIC for a socket with nothing to read
#                (net.core.busy_poll, for epoll, as tokio waits; net.core.busy_read), on every machine; 0
#                none, as the guide's chapter advises: it holds a tokio node's slowest messages up for
#                milliseconds, and a spinning node's sockets are never waited on, so never polled. It was
#                50 until 0.15.2: BUSY_POLL=50 compares with those runs. Several, space-separated: each
#                run with each. PIN=0 BUSY_POLL=0 leaves the machines as they started.
#   DRIVERS      tokio: how the nodes run, each remote run with each, space-separated: tokio (its
#                multi-threaded runtime) or spin (serve --spin: three threads that never sleep). A
#                run's table is <run>-<driver>.md where DRIVERS has both; local is in-process, so it
#                runs once, as tokio.
#   CLIENT_DRIVERS  tokio: how the benchmark's clients run, each remote run with each, space-separated:
#                tokio, or spin (BENCH_SPIN_CLIENT: one thread that never sleeps; its throughput runs
#                are that thread's limit, not the nodes'). A run's table is <run>-client-<driver>.md where
#                CLIENT_DRIVERS has both.
#   PROBE        1: before the runs, what the machines do without turbofan, into probe.txt: TCP round
#                trips between each two (sockperf), waiting and spinning, with each BUSY_POLL of 0 and 50;
#                and on each node a small append and its sync (scripts/sync-probe.py), to a file that
#                grows and to one with its space written ahead.
#   LEASES       0: the nodes' read lease in ms (serve --read-lease), 0 for none: each remote run with
#                each, space-separated, its table <run>-lease<ms>.md where LEASES has several or
#                isn't 0. Under the nodes' election timeout (300 ms): 270, say.
#   BUILDS       HEAD: the commits the nodes run, space-separated: each remote run with each in turn, to
#                compare them on one cluster, its table <run>-<commit>.md where BUILDS has several. Each
#                is built in a directory of its own; the benchmark driving them is always HEAD's.
#   SNAPSHOTS    0: how often the nodes snapshot, in entries (BENCH_SNAPSHOT_EVERY), 0 for the default:
#                each remote run with each, space-separated, its table <run>-snap<entries>.md where
#                SNAPSHOTS has several or isn't 0. Every one of BUILDS must have it in its echo.
#   RATES        none: messages a second, comma-separated (BENCH_RATES): every run adds one at each.
#   ROUNDS       1: how many times the runs go round, every PIN and BUSY_POLL in turn each time, so
#                that they're compared on one cluster, interleaved. A run's table is <run>.md, with
#                -pin, -bp<µs> and -r<round> where PIN, BUSY_POLL or ROUNDS has several.
#   PROFILE      1: profile every run with samply, each node and the benchmark, the build with
#                frame pointers and line tables. Each run's profiles go beside its table
#                (<run>-node<i>.json.gz, <run>-bench.json.gz, with their .syms.json), and its
#                cluster's status, which names the leader (<run>-status.txt): `samply load` one,
#                or read it as JSON. The profiler costs a fifth to a third of the throughput
#                (c9gd at c4d1f5f: writes 2.14M msgs/s profiled, 2.71M not; queries 2.98M, 4.35M):
#                compare profiled runs only with each other, and never use them for the guide's figures.
set -euo pipefail
cd "$(dirname "$0")/.."

export AWS_REGION=${REGION:-us-east-1}
TYPE=${TYPE:-c6id.2xlarge}
BENCH_SECS=${BENCH_SECS:-10}
MAX_MINUTES=${MAX_MINUTES:-180}
RUNS=${RUNS:-local nvme nvme-fsync nvme-tls nvme-tls-fsync ebs-fsync}
PROFILE=${PROFILE:-0}
NIC_COALESCE_OFF=${NIC_COALESCE_OFF:-1}
PIN=${PIN:-1} BUSY_POLL=${BUSY_POLL:-0} ROUNDS=${ROUNDS:-1} DRIVERS=${DRIVERS:-tokio}
CLIENT_DRIVERS=${CLIENT_DRIVERS:-tokio} PROBE=${PROBE:-0}
LEASES=${LEASES:-0} BUILDS=${BUILDS:-HEAD} SNAPSHOTS=${SNAPSHOTS:-0} RATES=${RATES:-}
[[ -z $RATES || $RATES =~ ^[1-9][0-9]*(,[1-9][0-9]*)*$ ]] || { echo "RATES are msgs/s, comma-separated, not $RATES" >&2; exit 2; }
for n in $SNAPSHOTS; do [[ $n =~ ^(0|[1-9][0-9]*)$ ]] || { echo "SNAPSHOTS are in entries, not $n" >&2; exit 2; }; done
# As commits, so that a name that moves meanwhile doesn't matter.
COMMITS=''
for build in $BUILDS; do
    commit=$(git rev-parse --verify --quiet --short "$build^{commit}") || { echo "BUILDS: no commit $build" >&2; exit 2; }
    COMMITS+="${COMMITS:+ }$commit"
done
for ms in $LEASES; do [[ $ms =~ ^[0-9]+$ ]] || { echo "LEASES are in ms, not $ms" >&2; exit 2; }; done
for driver in $DRIVERS; do [[ $driver == tokio || $driver == spin ]] || { echo "DRIVERS are tokio or spin, not $driver" >&2; exit 2; }; done
for driver in $CLIENT_DRIVERS; do [[ $driver == tokio || $driver == spin ]] || { echo "CLIENT_DRIVERS are tokio or spin, not $driver" >&2; exit 2; }; done
[[ $PROBE == 0 || $PROBE == 1 ]] || { echo "PROBE is 0 or 1, not $PROBE" >&2; exit 2; }
for pin in $PIN; do [[ $pin == 0 || $pin == 1 ]] || { echo "PIN is 0, 1 or both, not $pin" >&2; exit 2; }; done
for us in $BUSY_POLL; do [[ $us =~ ^[0-9]+$ ]] || { echo "BUSY_POLL is in µs, not $us" >&2; exit 2; }; done
[[ $ROUNDS =~ ^[1-9][0-9]*$ ]] || { echo "ROUNDS is a count, not $ROUNDS" >&2; exit 2; }
[[ $NIC_COALESCE_OFF == 0 || $NIC_COALESCE_OFF == 1 ]] || { echo "NIC_COALESCE_OFF is 0 or 1" >&2; exit 2; }
[[ $PROFILE == 0 || $PROFILE == 1 ]] || { echo "PROFILE is 0 or 1, not $PROFILE" >&2; exit 2; }
SAMPLY_VERSION=0.13.1
TAG=turbofan-bench
HOME_DIR=/home/ubuntu
ADMIN_TOKEN=bench-admin
PEER_TOKEN=bench-peer

log() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

# Everything tagged by any run: instances first, which the rest can't be deleted under.
clean() {
    local filter="Name=tag-key,Values=$TAG"
    local ids
    ids=$(aws ec2 describe-instances --filters "$filter" \
        "Name=instance-state-name,Values=pending,running,stopping,stopped" \
        --query 'Reservations[].Instances[].InstanceId' --output text)
    if [[ -n $ids ]]; then
        log "terminating $ids"
        # shellcheck disable=SC2086 # one ID a word
        aws ec2 terminate-instances --instance-ids $ids >/dev/null
        # shellcheck disable=SC2086
        aws ec2 wait instance-terminated --instance-ids $ids
    fi
    for sg in $(aws ec2 describe-security-groups --filters "$filter" --query 'SecurityGroups[].GroupId' --output text); do
        log "deleting security group $sg"
        aws ec2 delete-security-group --group-id "$sg" >/dev/null
    done
    for pg in $(aws ec2 describe-placement-groups --filters "$filter" --query 'PlacementGroups[].GroupName' --output text); do
        log "deleting placement group $pg"
        aws ec2 delete-placement-group --group-name "$pg"
    done
    for key in $(aws ec2 describe-key-pairs --filters "$filter" --query 'KeyPairs[].KeyName' --output text); do
        log "deleting key pair $key"
        aws ec2 delete-key-pair --key-name "$key"
    done
}

if [[ ${1:-} == clean ]]; then
    clean
    exit 0
elif [[ $# -gt 0 ]]; then
    sed -n '2,6p' "$0" >&2
    exit 2
fi

for tool in aws jq openssl ssh git; do
    command -v "$tool" >/dev/null || { echo "needs $tool" >&2; exit 1; }
done
aws sts get-caller-identity >/dev/null || { echo "the aws CLI isn't logged in: aws login (or aws configure sso)" >&2; exit 1; }
if [[ -n $(git status --porcelain --untracked-files=no) ]]; then
    log "warning: uncommitted changes aren't benchmarked; it builds HEAD, $(git rev-parse --short HEAD)"
fi

RUN=$TAG-$(date +%Y%m%d-%H%M%S)
OUT=target/aws-bench/$RUN
mkdir -p "$OUT"
KEY=$OUT/key
TAGS="ResourceType=instance,Tags=[{Key=$TAG,Value=$RUN}]"

# From here, whatever happens, what this run made is deleted.
SG='' PG='' IDS=''
cleanup() {
    local status=$?
    trap - EXIT INT TERM
    log "cleaning up $RUN"
    if [[ -n $IDS ]]; then
        # shellcheck disable=SC2086
        aws ec2 terminate-instances --instance-ids $IDS >/dev/null || true
        # shellcheck disable=SC2086
        aws ec2 wait instance-terminated --instance-ids $IDS || true
    fi
    [[ -n $SG ]] && { aws ec2 delete-security-group --group-id "$SG" >/dev/null || true; }
    [[ -n $PG ]] && { aws ec2 delete-placement-group --group-name "$PG" || true; }
    aws ec2 delete-key-pair --key-name "$RUN" >/dev/null 2>&1 || true
    rm -f "$KEY"
    left=$(aws ec2 describe-instances --filters "Name=tag:$TAG,Values=$RUN" \
        "Name=instance-state-name,Values=pending,running,stopping,stopped" \
        --query 'Reservations[].Instances[].InstanceId' --output text || echo unknown)
    if [[ -n $left ]]; then
        log "WARNING: instances may still be running ($left): run scripts/aws-bench.sh clean"
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# A zone that has the type, and the default VPC's subnet there.
AZ=${AZ:-$(aws ec2 describe-instance-type-offerings --location-type availability-zone \
    --filters "Name=instance-type,Values=$TYPE" --query 'InstanceTypeOfferings[0].Location' --output text)}
[[ $AZ != None ]] || { echo "$TYPE isn't offered in $AWS_REGION" >&2; exit 1; }
SUBNET=$(aws ec2 describe-subnets --filters "Name=availability-zone,Values=$AZ" "Name=default-for-az,Values=true" \
    --query 'Subnets[0].SubnetId' --output text)
VPC=$(aws ec2 describe-subnets --subnet-ids "$SUBNET" --query 'Subnets[0].VpcId' --output text)
# Ubuntu for the type's architecture: x86 or Graviton.
ARCH=$(aws ec2 describe-instance-types --instance-types "$TYPE" \
    --query 'InstanceTypes[0].ProcessorInfo.SupportedArchitectures[0]' --output text)
[[ $ARCH == x86_64 ]] && ARCH=amd64
AMI=resolve:ssm:/aws/service/canonical/ubuntu/server/24.04/stable/current/$ARCH/hvm/ebs-gp3/ami-id
# The build's flags, for the architecture: unset, Graviton's instructions, which every Graviton
# since the second has. With PROFILE, stacks samply can walk and name; the same for every cargo
# command there, else it rebuilds without.
[[ $ARCH == arm64 ]] && RUSTFLAGS=${RUSTFLAGS--C target-feature=+lse,+crc}
RUSTFLAGS=${RUSTFLAGS:-}
[[ $PROFILE == 1 ]] && RUSTFLAGS="-C force-frame-pointers=yes $RUSTFLAGS"
CARGO_ENV=''
[[ -n $RUSTFLAGS ]] && CARGO_ENV="RUSTFLAGS='${RUSTFLAGS% }'"
[[ $PROFILE == 1 ]] && CARGO_ENV+=" CARGO_PROFILE_RELEASE_DEBUG=line-tables-only"
MY_IP=$(curl -fsS https://checkip.amazonaws.com)
log "$RUN: 4 × $TYPE in $AZ, SSH from $MY_IP"

aws ec2 create-key-pair --key-name "$RUN" --key-type ed25519 \
    --tag-specifications "ResourceType=key-pair,Tags=[{Key=$TAG,Value=$RUN}]" \
    --query KeyMaterial --output text >"$KEY"
chmod 400 "$KEY"
SG=$(aws ec2 create-security-group --group-name "$RUN" --description "$RUN" --vpc-id "$VPC" \
    --tag-specifications "ResourceType=security-group,Tags=[{Key=$TAG,Value=$RUN}]" --query GroupId --output text)
aws ec2 authorize-security-group-ingress --group-id "$SG" --protocol tcp --port 22 --cidr "$MY_IP/32" >/dev/null
# The nodes and the clients reach each other on any port.
aws ec2 authorize-security-group-ingress --group-id "$SG" --protocol -1 --source-group "$SG" >/dev/null
aws ec2 create-placement-group --group-name "$RUN" --strategy cluster \
    --tag-specifications "ResourceType=placement-group,Tags=[{Key=$TAG,Value=$RUN}]" >/dev/null
PG=$RUN

# One request, as a cluster placement group wants. A shutdown terminates, and each shuts itself
# down after MAX_MINUTES.
IDS=$(aws ec2 run-instances --count 4 --instance-type "$TYPE" --image-id "$AMI" --key-name "$RUN" \
    --subnet-id "$SUBNET" --security-group-ids "$SG" --placement "GroupName=$PG" \
    --associate-public-ip-address --instance-initiated-shutdown-behavior terminate \
    --metadata-options HttpTokens=required \
    --block-device-mappings 'DeviceName=/dev/sda1,Ebs={VolumeSize=40,VolumeType=gp3,DeleteOnTermination=true}' \
    --tag-specifications "$TAGS" "ResourceType=volume,Tags=[{Key=$TAG,Value=$RUN}]" \
    --user-data "$(printf '#!/bin/sh\nshutdown -h +%s\n' "$MAX_MINUTES")" \
    --query 'Instances[].InstanceId' --output text)
log "launched $IDS"
# shellcheck disable=SC2086
aws ec2 wait instance-running --instance-ids $IDS
# shellcheck disable=SC2086
read -r -a PUBLIC <<<"$(aws ec2 describe-instances --instance-ids $IDS \
    --query 'Reservations[].Instances[].PublicIpAddress' --output text)"
# shellcheck disable=SC2086
read -r -a PRIVATE <<<"$(aws ec2 describe-instances --instance-ids $IDS \
    --query 'Reservations[].Instances[].PrivateIpAddress' --output text)"
# The first three the nodes, the fourth the clients'.
CLIENT=${PUBLIC[3]}

SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$OUT/known_hosts"
    -o ConnectTimeout=5 -o ConnectionAttempts=6 -o ServerAliveInterval=15 -o BatchMode=yes)
on() { local host=$1; shift; "${SSH[@]}" "ubuntu@$host" "$@"; }
# Up once cloud-init is done and a second connection works too: until then sshd may restart, and a
# first connection's success doesn't last (it had, cloud-init said done, and the next timed out).
for host in "${PUBLIC[@]}"; do
    for _ in $(seq 60); do
        on "$host" 'cloud-init status --wait >/dev/null; true' 2>/dev/null && on "$host" true 2>/dev/null && break
        sleep 5
    done
    on "$host" true
done
log "SSH up"

# The instance store, on /data; the clients' machine gets Rust and the source. Each waited for
# by its own PID: a bare `wait` succeeds whatever they did.
PIDS=()
for host in "${PUBLIC[@]}"; do
    on "$host" 'set -e
        dev=$(lsblk -dno NAME,MODEL | awk "/Instance Storage/ {print \"/dev/\" \$1; exit}")
        [ -n "$dev" ] || { echo "no instance store: a d type is needed" >&2; exit 1; }
        sudo mkfs.ext4 -q -F "$dev" && sudo mkdir -p /data && sudo mount "$dev" /data
        sudo chown ubuntu /data && mkdir -p /home/ubuntu/ebs
        sudo apt-get -qq update && sudo NEEDRESTART_SUSPEND=1 DEBIAN_FRONTEND=noninteractive apt-get -qq install -y libjemalloc2 >/dev/null
        test -f /usr/lib/$(uname -m)-linux-gnu/libjemalloc.so.2' &
    PIDS+=($!)
done
for pid in "${PIDS[@]}"; do wait "$pid"; done
# Each machine's NIC interrupt moderation, recorded, and with NIC_COALESCE_OFF turned off: the
# default route's, its one NIC (a route to one of its own addresses is loopback's).
for i in "${!PUBLIC[@]}"; do
    on "${PUBLIC[i]}" "set -e
        dev=\$(ip -o route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if (\$i == \"dev\") print \$(i + 1)}')
        echo \"machine $i: \$dev, \$(ethtool -i \$dev | awk '/^driver/ {print \$2}')\"
        sudo ethtool -c \$dev | grep -E 'Adaptive|rx-usecs:|tx-usecs:'
        if [ $NIC_COALESCE_OFF = 1 ]; then
            sudo ethtool -C \$dev adaptive-rx off 2>/dev/null || true
            sudo ethtool -C \$dev rx-usecs 0 tx-usecs 0
            echo after:
            sudo ethtool -c \$dev | grep -E 'Adaptive|rx-usecs:|tx-usecs:'
        fi"
done >"$OUT/nic.txt"
git archive --format=tar HEAD | on "$CLIENT" 'mkdir -p src && tar -x -C src'
log "building $(git rev-parse --short HEAD) on the clients' machine"
on "$CLIENT" "set -e
    sudo NEEDRESTART_SUSPEND=1 DEBIAN_FRONTEND=noninteractive apt-get -qq install -y build-essential >/dev/null
    curl -fsS https://sh.rustup.rs | sh -s -- -y -q --profile minimal >/dev/null
    . ~/.cargo/env && cd src ${CARGO_ENV:+&& export $CARGO_ENV}
    cargo build -q --release -p turbofan --example echo --features tls
    cargo bench -q --no-run -p turbofan --bench cluster --features tls"
# The nodes' binaries, builds/<commit>/echo: each commit's source and target its own, since in one
# target cargo takes git archive's old mtimes for a build that's fresh.
for commit in $COMMITS; do
    log "building the nodes' $commit"
    on "$CLIENT" "mkdir -p builds/$commit/src"
    git archive --format=tar "$commit" | on "$CLIENT" "tar -x -C builds/$commit/src"
    on "$CLIENT" "set -e
        . ~/.cargo/env && cd builds/$commit/src ${CARGO_ENV:+&& export $CARGO_ENV}
        cargo build -q --release -p turbofan --example echo --features tls
        cp target/release/examples/echo ../echo
        if [ '$SNAPSHOTS' != 0 ] && ! grep -q BENCH_SNAPSHOT_EVERY ../echo; then
            echo \"$commit's echo doesn't take SNAPSHOTS\" >&2; exit 1
        fi"
done
on "$CLIENT" 'sha256sum builds/*/echo' >"$OUT/builds.txt"
if [[ $PROFILE == 1 ]]; then
    log "building samply $SAMPLY_VERSION"
    on "$CLIENT" ". ~/.cargo/env && cargo install -q --locked samply@$SAMPLY_VERSION"
    # Every process sampled, the kernel's stacks named, without root.
    for host in "${PUBLIC[@]}"; do
        on "$host" 'sudo sysctl -q kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0'
    done
fi
# The binaries to the nodes, from the clients' machine, by the nodes' private addresses.
scp -q -i "$KEY" -o UserKnownHostsFile="$OUT/known_hosts" "$KEY" "ubuntu@$CLIENT:.ssh/id_ed25519"
for ip in "${PRIVATE[@]:0:3}"; do
    for commit in $COMMITS; do
        # Still called echo there, for pgrep.
        on "$CLIENT" "ssh -n -o StrictHostKeyChecking=accept-new ubuntu@$ip mkdir -p builds/$commit &&
            scp -q builds/$commit/echo ubuntu@$ip:builds/$commit/echo"
    done
    if [[ $PROFILE == 1 ]]; then
        on "$CLIENT" "scp -q .cargo/bin/samply ubuntu@$ip:samply"
    fi
done

# TLS: one certificate for every node, naming their private addresses, signed by a CA of this run.
certify() {
    local dir=$1; shift
    local sans
    sans=$(printf 'IP:%s,' "$@")
    mkdir -p "$dir"
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=bench-ca \
        -keyout "$dir/ca.key" -out "$dir/ca.pem" 2>/dev/null
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=bench-node \
        -keyout "$dir/node.key" -out "$dir/node.csr" 2>/dev/null
    openssl x509 -req -in "$dir/node.csr" -CA "$dir/ca.pem" -CAkey "$dir/ca.key" -days 2 -out "$dir/node.pem" \
        -extfile <(printf 'subjectAltName=%s\nextendedKeyUsage=serverAuth,clientAuth\n' "${sans%,}") 2>/dev/null
}
certify "$OUT/certs" "${PRIVATE[@]:0:3}"
for host in "${PUBLIC[@]}"; do
    tar --no-xattrs -c -C "$OUT" certs/ca.pem certs/node.pem certs/node.key | on "$host" 'tar -x'
done

list() { local port=$1 i out=''; for i in 1 2 3; do out+="$i=${PRIVATE[i-1]}:$port,"; done; echo "${out%,}"; }
FLAGS="--peers $(list 7001) --clients $(list 7101) --admin $(list 7201)"
TLS_FLAGS='--tls-cert certs/node.pem --tls-key certs/node.key --tls-peer-ca certs/ca.pem'
CLIENTS=$(list 7101 | sed 's/[0-9]=//g')
# Expanded on each machine: its own architecture's path.
JEMALLOC='LD_PRELOAD=/usr/lib/$(uname -m)-linux-gnu/libjemalloc.so.2'
# With PIN=1, what starts the nodes and the benchmark on every CPU but 0 (tune's): expanded on
# each machine. nproc --all, since plain nproc counts only the CPUs this shell may use.
PINNED=''
# The driver's flag for the nodes: --spin, or none.
SPIN=''
# The benchmark's setting for its clients, or none.
SPIN_CLIENT=''
# The read lease's flag for the nodes: --read-lease <ms>, or none.
LEASE=''
# The commit whose build the nodes run, and its setting for how often they snapshot, or none.
COMMIT=${COMMITS%% *}
SNAPSHOT=''
# The benchmark's runs at a rate, or none.
RATE_ENV=${RATES:+BENCH_RATES=$RATES}

# Every machine's interrupts and busy polling, for a PIN and a BUSY_POLL: interrupts on CPU 0 with
# irqbalance stopped, or back on every CPU and irqbalance running, as the machine started. An
# interrupt that can't move (a per-CPU timer's) keeps its place. What it set, each time, is in
# tuning.txt.
tune() {
    local pin=$1 us=$2 host
    for host in "${PUBLIC[@]}"; do
        on "$host" "set -e
            sudo sysctl -q net.core.busy_poll=$us net.core.busy_read=$us
            if [ $pin = 1 ]; then
                sudo systemctl stop irqbalance 2>/dev/null || true; cpus=0
            else
                cpus=0-\$((\$(nproc --all) - 1))
            fi
            for irq in /proc/irq/[0-9]*; do echo \$cpus | sudo tee \$irq/smp_affinity_list >/dev/null 2>&1 || true; done
            [ $pin = 1 ] || sudo systemctl start irqbalance 2>/dev/null || true
            nic=\$(grep -E 'ena|Tx-Rx' /proc/interrupts | awk '{sub(\":\", \"\", \$1); print \$1}' |
                while read -r irq; do cat /proc/irq/\$irq/effective_affinity_list; done | sort -u | tr '\\n' ' ')
            echo \"\$(hostname): pin $pin, busy_poll \$(sysctl -n net.core.busy_poll), busy_read \$(sysctl -n net.core.busy_read), the NIC's interrupts on \$nic\""
    done >>"$OUT/tuning.txt"
    PINNED=''
    [[ $pin == 1 ]] && PINNED='taskset -c 1-$(($(nproc --all) - 1))'
    return 0
}

# The benchmark's command on the clients' machine, `envs` before it: with PROFILE, cargo runs its
# binary under samply (cargo knows where it is, which changes), the profile to `profile` there.
bench() {
    local envs=$1 profile=$2 runner=''
    if [[ $PROFILE == 1 ]]; then
        runner="--config 'target.\"cfg(all())\".runner=\"$HOME_DIR/.cargo/bin/samply record --save-only --unstable-presymbolicate -o $profile --\"'"
    fi
    echo ". ~/.cargo/env && cd src ${CARGO_ENV:+&& export $CARGO_ENV} && $envs $PINNED cargo bench -q -p turbofan --bench cluster --features tls $runner"
}

# A profile samply wrote on `host`, `file` there without its extension, to `out` here, and gone
# from there.
fetch_profile() {
    local host=$1 file=$2 out=$3
    on "$host" "cat $file.json.gz" >"$out.json.gz"
    on "$host" "cat $file.json.syms.json" >"$out.json.syms.json"
    on "$host" "rm -f $file.json.gz $file.json.syms.json"
}

# One remote run: the nodes started with `extra` flags and their logs under `data`, a leader
# waited for, the benchmark run against them, and the nodes stopped and their data removed.
remote() {
    local name=$1 data=$2 extra=$3 fsync=$4 tls=$5 i status_tls='' bench_tls=''
    for i in 1 2 3; do
        on "${PUBLIC[i-1]}" "TURBOFAN_ADMIN_TOKEN=$ADMIN_TOKEN TURBOFAN_PEER_TOKEN=$PEER_TOKEN $JEMALLOC \
            $SNAPSHOT $PINNED nohup builds/$COMMIT/echo serve --id $i --data $data/n$i $FLAGS $extra $SPIN $LEASE >node.log 2>&1 </dev/null &"
    done
    if [[ $tls == 1 ]]; then
        status_tls='--tls-ca certs/ca.pem'
        bench_tls="BENCH_TLS_CA=$HOME_DIR/certs/ca.pem"
    fi
    if ! on "$CLIENT" "for _ in \$(seq 100); do
            TURBOFAN_ADMIN_TOKEN=$ADMIN_TOKEN src/target/release/examples/echo status --admin ${PRIVATE[0]}:7201 \
                $status_tls 2>/dev/null | grep -q '^leader [0-9]' && exit 0
            sleep 0.2
        done; exit 1"; then
        for i in 1 2 3; do echo "node $i:" >&2; on "${PUBLIC[i-1]}" 'tail -20 node.log' >&2; done
        echo "$name: no leader elected" >&2
        return 1
    fi
    for i in 1 2 3; do
        on "${PUBLIC[i-1]}" 'grep -q libjemalloc /proc/$(pgrep -x echo)/maps' ||
            { echo "$name: node $i isn't on jemalloc" >&2; return 1; }
    done
    if [[ $PROFILE == 1 ]]; then
        for i in 1 2 3; do
            on "${PUBLIC[i-1]}" 'nohup ./samply record --save-only --unstable-presymbolicate -o profile.json.gz \
                -p "$(pgrep -x echo)" >samply.log 2>&1 </dev/null &'
        done
    fi
    # Which node leads: whose profile is the leader's, and which of the probe's round trips are a message's.
    on "$CLIENT" "TURBOFAN_ADMIN_TOKEN=$ADMIN_TOKEN src/target/release/examples/echo status \
        --admin ${PRIVATE[0]}:7201 $status_tls" >"$OUT/$name-status.txt"
    log "run $name"
    on "$CLIENT" "$(bench "BENCH_SECS=$BENCH_SECS BENCH_CLUSTER=$CLIENTS BENCH_FSYNC=$fsync $SPIN_CLIENT $RATE_ENV $bench_tls $JEMALLOC" \
        "$HOME_DIR/bench.json.gz")" | tee "$OUT/$name.md"
    for i in 1 2 3; do
        # By name: `-f 'echo serve'` matches this command's own shell too, and kills it.
        on "${PUBLIC[i-1]}" "pkill -TERM -x echo || true
            while pgrep -x echo >/dev/null; do sleep 0.2; done
            rm -rf $data/n$i"
        if [[ $PROFILE == 1 ]]; then
            # samply stops once what it samples does; told to, should it not have.
            on "${PUBLIC[i-1]}" 'pkill -INT -x samply || true
                while pgrep -x samply >/dev/null; do sleep 0.2; done'
            fetch_profile "${PUBLIC[i-1]}" profile "$OUT/$name-node$i"
        fi
    done
    if [[ $PROFILE == 1 ]]; then
        fetch_profile "$CLIENT" bench "$OUT/$name-bench"
    fi
}

# One of RUNS, its table and profiles named `name`.
one() {
    local run=$1 name=$2
    case $run in
        local)
            log "run $name"
            on "$CLIENT" "mkdir -p /data/tmp && $(bench "TMPDIR=/data/tmp BENCH_SECS=$BENCH_SECS $RATE_ENV $JEMALLOC" \
                "$HOME_DIR/bench.json.gz")" | tee "$OUT/$name.md"
            if [[ $PROFILE == 1 ]]; then
                fetch_profile "$CLIENT" bench "$OUT/$name-bench"
            fi
            ;;
        nvme) remote "$name" /data --no-fsync 0 0 ;;
        nvme-fsync) remote "$name" /data '' 1 0 ;;
        nvme-tls) remote "$name" /data "$TLS_FLAGS --no-fsync" 0 1 ;;
        nvme-tls-fsync) remote "$name" /data "$TLS_FLAGS" 1 1 ;;
        ebs-fsync) remote "$name" "$HOME_DIR/ebs" '' 1 0 ;;
        *) echo "no run $run" >&2; exit 2 ;;
    esac
}

# PROBE's: machine 0 to 2 the nodes, 3 the clients'.
probe() {
    local us from to mode host
    for host in "${PUBLIC[@]}"; do
        on "$host" 'sudo NEEDRESTART_SUSPEND=1 DEBIAN_FRONTEND=noninteractive apt-get -qq install -y sockperf >/dev/null'
    done
    for us in 0 50; do
        tune 1 "$us"
        for mode in '' --nonblocked; do
            for host in "${PUBLIC[@]}"; do
                on "$host" "$PINNED nohup sockperf server --tcp -p 7001 $mode >sockperf.log 2>&1 </dev/null &"
            done
            sleep 1
            for from in 3 0 1; do
                for to in 0 1 2; do
                    [[ $from == 3 || $from -lt $to ]] || continue
                    echo "== round trip $from to $to, busy_poll $us, ${mode:-waiting}"
                    on "${PUBLIC[from]}" "$PINNED sockperf ping-pong --tcp --full-rtt -i ${PRIVATE[to]} -p 7001 -m 128 -t 3 $mode" |
                        grep -E 'Summary|percentile (50|99)\.0'
                done
            done
            for host in "${PUBLIC[@]}"; do on "$host" 'pkill -INT -x sockperf; while pgrep -x sockperf >/dev/null; do sleep 0.2; done'; done
        done
    done
    for from in 0 1 2; do
        echo "== sync, node $from"
        on "${PUBLIC[from]}" "$PINNED python3 - /data" <scripts/sync-probe.py
    done
}
if [[ $PROBE == 1 ]]; then
    log "probing the network and the drives"
    probe | tee "$OUT/probe.txt"
fi

NAMES=()
# The PIN and busy polling the machines have, once tuned.
TUNED=''
for round in $(seq "$ROUNDS"); do
    for pin in $PIN; do
        for us in $BUSY_POLL; do
            for run in $RUNS; do
                for driver in $DRIVERS; do
                    for ms in $LEASES; do
                        for entries in $SNAPSHOTS; do
                            for commit in $COMMITS; do
                                for clients in $CLIENT_DRIVERS; do
                                    # In-process: what the nodes run with changes nothing, so once.
                                    [[ $run == local && "$driver $ms $entries $commit $clients" != \
                                        "${DRIVERS%% *} ${LEASES%% *} ${SNAPSHOTS%% *} ${COMMITS%% *} ${CLIENT_DRIVERS%% *}" ]] && continue
                                    SPIN='' SPIN_CLIENT='' LEASE='' SNAPSHOT='' COMMIT=$commit name=$run
                                    [[ $driver == spin ]] && SPIN=--spin
                                    [[ $clients == spin ]] && SPIN_CLIENT=BENCH_SPIN_CLIENT=1
                                    [[ $ms != 0 ]] && LEASE="--read-lease $ms"
                                    [[ $entries != 0 ]] && SNAPSHOT="BENCH_SNAPSHOT_EVERY=$entries"
                                    if [[ $run != local ]]; then
                                        [[ $DRIVERS == *' '* ]] && name+=-$driver
                                        [[ $LEASES == *' '* || $LEASES != 0 ]] && name+=-lease$ms
                                        [[ $SNAPSHOTS == *' '* || $SNAPSHOTS != 0 ]] && name+=-snap$entries
                                        [[ $COMMITS == *' '* ]] && name+=-$commit
                                        [[ $CLIENT_DRIVERS == *' '* ]] && name+=-client-$clients
                                    fi
                                    [[ $PIN == *' '* && $pin == 1 ]] && name+=-pin
                                    [[ $BUSY_POLL == *' '* ]] && name+=-bp$us
                                    [[ $ROUNDS -gt 1 ]] && name+=-r$round
                                    # With both 0, the machines as they started.
                                    if [[ $PIN$BUSY_POLL != 00 && $TUNED != "$pin $us" ]]; then
                                        tune "$pin" "$us"
                                        TUNED="$pin $us"
                                    fi
                                    one "$run" "$name"
                                    NAMES+=("$name")
                                done
                            done
                        done
                    done
                done
            done
        done
    done
done

# What it ran on, for the guide.
{
    echo "# $RUN"
    echo
    echo "turbofan $(git rev-parse --short HEAD), $TYPE in $AZ ($AWS_REGION), $BENCH_SECS s a run, on jemalloc."
    [[ -n $RUSTFLAGS ]] && echo && echo "RUSTFLAGS=${RUSTFLAGS% }"
    [[ $NIC_COALESCE_OFF == 1 ]] && echo && echo "NIC interrupt moderation off (NIC_COALESCE_OFF=1)."
    [[ $DRIVERS != tokio ]] && echo && echo "DRIVERS=$DRIVERS (spin: serve --spin)."
    [[ $CLIENT_DRIVERS != tokio ]] && echo && echo "CLIENT_DRIVERS=$CLIENT_DRIVERS (spin: BENCH_SPIN_CLIENT=1)."
    [[ $LEASES != 0 ]] && echo && echo "LEASES=$LEASES (ms: serve --read-lease; 0 none)."
    [[ $SNAPSHOTS != 0 ]] && echo && echo "SNAPSHOTS=$SNAPSHOTS (entries: BENCH_SNAPSHOT_EVERY; 0 the default)."
    echo && echo "The nodes' builds, by sha256:" && echo && sed 's/^/    /' "$OUT/builds.txt"
    [[ $PIN$BUSY_POLL != 00 ]] && echo && echo "PIN=$PIN, BUSY_POLL=$BUSY_POLL, ROUNDS=$ROUNDS: see tuning.txt."
    if [[ $PROFILE == 1 ]]; then
        echo
        echo "Profiled (PROFILE=1), with frame pointers: a fifth to a third slower, not figures for the guide."
    fi
    on "$CLIENT" 'echo; lscpu | grep "Model name"; uname -sr; . ~/.cargo/env && rustc --version
        lsblk -dno NAME,MODEL,SIZE | grep -v loop'
    for name in "${NAMES[@]}"; do
        echo
        echo "## $name"
        echo
        cat "$OUT/$name.md"
    done
} >"$OUT/results.md"
log "results in $OUT/results.md"
