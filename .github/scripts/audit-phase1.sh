#!/usr/bin/env bash
set -euo pipefail

mode="$1"
candidate="$2"
evidence="$3"
readonly baseline=80e609282de260d4712ddbdd5e3328c591e6a569
readonly revision="$(git rev-parse HEAD)"
readonly job_root="$(mktemp -d "$RUNNER_TEMP/datamorph-audit-XXXXXXXX")"
readonly image="datamorph-audit:$mode"

mkdir -p "$evidence" "$job_root/context/wheels/candidate"
cp "$candidate" "$job_root/context/wheels/candidate/"
cp -R benchmarks "$job_root/context/bench"
printf 'id\n11\nbad\n12\n' > "$job_root/context/bench/old.csv"
printf 'id\n21\nbad\n22\n23\n' > "$job_root/context/bench/new.csv"
uv export --locked --format requirements-txt --no-dev --no-emit-project --output-file "$job_root/context/requirements.txt"

if [[ "$mode" == baseline ]]; then
  mkdir "$job_root/baseline" "$job_root/context/wheels/baseline"
  git archive "$baseline" | tar -xf - -C "$job_root/baseline"
  (
    cd "$job_root/baseline"
    args=(--release --locked --zig --target x86_64-unknown-linux-gnu)
    args+=(--compatibility manylinux_2_28 --auditwheel check)
    args+=(--out "$job_root/context/wheels/baseline" --interpreter "$AUDIT_PYTHON")
    uvx --python 3.13 --from maturin==1.16.0 --with ziglang==0.15.2 maturin build "${args[@]}"
  )
fi

docker build --pull --tag "$image" --file - "$job_root/context" <<'DOCKERFILE'
FROM python:3.13.14-slim-bookworm
COPY requirements.txt /requirements.txt
RUN python -m pip install --no-cache-dir --require-hashes -r /requirements.txt
COPY wheels /wheels
RUN for variant in /wheels/*; do python -m pip install --no-cache-dir --no-deps --target "/opt/${variant##*/}" "$variant"/*.whl || exit; done
COPY bench /bench
ENV POLARS_MAX_THREADS=1
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONPATH=/opt/candidate
DOCKERFILE

docker image inspect "$image" > "$evidence/image.json"
docker image inspect --format '{{json .RepoDigests}}' python:3.13.14-slim-bookworm > "$evidence/base-image.json"
docker version > "$evidence/docker-version.txt"
uname -a > "$evidence/host-kernel.txt"
find "$job_root/context/wheels" -name '*.whl' -exec sha256sum {} + > "$evidence/wheels.sha256"

if [[ "$mode" == baseline ]]; then
  mkdir "$job_root/work"
  run_box() {
    local package="$1"
    shift
    local args=(--rm --network none --cpus=1 --memory=1g --memory-swap=1g)
    args+=(--volume "$job_root/work:/work" --env "PYTHONPATH=/opt/$package")
    docker run "${args[@]}" "$image" python /bench/audit_baseline.py "$@"
  }
  run_box candidate prepare /work
  cp "$job_root/work/inputs.json" "$evidence/inputs.json"
  for fmt in csv ndjson parquet; do
    for repeat in $(seq 0 10); do
      # Rotate implementation order so shared runner drift does not always
      # favour the same implementation.
      variants=(baseline candidate polars)
      for shift_by in 0 1 2; do
        variant="${variants[(repeat+shift_by)%3]}"
        package="$variant"
        sha="$revision"
        if [[ "$variant" == baseline ]]; then sha="$baseline"; fi
        if [[ "$variant" == polars ]]; then package=candidate; fi
        run_box "$package" measure /work "$fmt" "$variant" "$sha" "$repeat" | tee -a "$evidence/baseline.jsonl"
      done
    done
  done
  cp "$evidence/baseline.jsonl" "$job_root/work/baseline.jsonl"
  run_box candidate summarize /work/baseline.jsonl | tee "$evidence/baseline-summary.json"
elif [[ "$mode" == recovery ]]; then
  sudo apt-get -q update
  sudo apt-get -q install -y --no-install-recommends qemu-system-x86 linux-image-virtual busybox-static cpio zstd
  qemu-system-x86_64 --version > "$evidence/qemu-version.txt"
  vm="$job_root/vm"
  init="$job_root/init"
  root="$job_root/rootfs"
  mkdir -p "$vm" "$root" "$init"/{bin,dev,newroot,proc,sys,drivers}
  mapfile -t kernels < <(printf '%s\n' /boot/vmlinuz-*-generic | sort -V)
  kernel="${kernels[-1]}"
  version="${kernel#/boot/vmlinuz-}"
  sudo install -m 0644 "$kernel" "$vm/vmlinuz"
  cp /bin/busybox "$init/bin/busybox"
  {
    modprobe --set-version "$version" --show-depends virtio_pci
    modprobe --set-version "$version" --show-depends virtio_blk
    modprobe --set-version "$version" --show-depends ext4
  } > "$evidence/kernel-modules.txt"
  index=0
  while IFS= read -r module; do
    printf -v name '%04d.ko' "$index"
    case "$module" in
      *.zst) zstd -q -d -c "$module" > "$init/drivers/$name" ;;
      *.gz) gzip -d -c "$module" > "$init/drivers/$name" ;;
      *.xz) xz -d -c "$module" > "$init/drivers/$name" ;;
      *) cp "$module" "$init/drivers/$name" ;;
    esac
    index=$((index + 1))
  done < <(awk '$1 == "insmod" && !seen[$2]++ {print $2}' "$evidence/kernel-modules.txt")
  cat > "$init/init" <<'GUEST'
#!/bin/busybox sh
set -eu
bb=/bin/busybox
$bb mount -t devtmpfs devtmpfs /dev
$bb mount -t proc proc /proc
$bb mount -t sysfs sysfs /sys
for module in /drivers/*.ko; do
    if [ -f "$module" ]; then $bb insmod "$module"; fi
done
for attempt in $($bb seq 1 10); do
    if [ -b /dev/vda ] && [ -b /dev/vdb ]; then break; fi
    $bb sleep 1
done
$bb mount -t ext4 -o ro /dev/vda /newroot
$bb mount -t ext4 -o data=ordered /dev/vdb /newroot/work
$bb mount --move /dev /newroot/dev
$bb mount --move /proc /newroot/proc
$bb mount --move /sys /newroot/sys
export PYTHONPATH=/opt/candidate PYTHONDONTWRITEBYTECODE=1 POLARS_MAX_THREADS=1
exec $bb switch_root /newroot /usr/local/bin/python /bench/audit_recovery.py guest
GUEST
  chmod 0755 "$init/init"
  (cd "$init" && find . -print0 | cpio --null -o -H newc | gzip > "$vm/initrd.gz")
  container="$(docker create "$image")"
  trap 'docker rm "$container" >/dev/null' EXIT
  docker export "$container" | sudo tar -xf - -C "$root"
  sudo mkdir -p "$root"/{dev,proc,sys,work}
  truncate -s 768M "$vm/guest.ext4"
  sudo mkfs.ext4 -q -F -d "$root" "$vm/guest.ext4"
  uv pip install --python "$AUDIT_PYTHON" --no-deps "$candidate"
  "$AUDIT_PYTHON" benchmarks/audit_recovery.py host "$vm" "$evidence"
else
  echo "unknown Phase 1 qualification: $mode" >&2
  exit 2
fi
