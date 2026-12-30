#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
mkdir -p ../.work/scale ../.work/go-tmp
export TMPDIR="$PWD/../.work/go-tmp" GOTMPDIR="$PWD/../.work/go-tmp"
out="$PWD/../.work/scale"
run=$(mktemp -d "$out/run-XXXXXXXX")
echo "压测目录 $run"
if [ "$#" = 0 ]; then
    set -- detail mixed push rank historical
fi
python3 cmd/loadtest/build_scale.py
for mode in "$@"; do
    case "$mode" in
        historical) python3 cmd/loadtest/build_scale.py --historical ;;
        detail|push|mixed|rank) ;;
        *) echo "未知场景 $mode" >&2; exit 1 ;;
    esac
done

# 每组独占容器和数据卷。只清理本次运行创建的项目。
compose() {
    docker compose -p "bili-scale-$$" -f cmd/loadtest/compose.yaml "$@"
}
cleanup() {
    compose down -v >>"$run/compose.log" 2>&1
}
status=0
trap cleanup EXIT
trap 'exit 1' INT TERM
for mode in "$@"; do
    echo "$(date) 开始 $mode"
    compose up -d --wait >>"$run/compose.log" 2>&1
    compose exec -T broker sh /home/rocketmq/loadtest-init-topics.sh >>"$run/compose.log" 2>&1
    binary=bench
    scene=$mode
    if [ "$mode" = historical ]; then
        binary=historical
        scene=rank
    fi
    if ! "$out/$binary" -scale "$scene" -timeout 2h -output "$run/$mode.jsonl" > /dev/null 2>"$run/$mode.err"; then
        tail -n 10 "$run/$mode.err" >&2
        status=1
        echo "$(date) $mode 存在失败记录" >&2
    else
        echo "$(date) 完成 $mode"
    fi
    cleanup
done
trap - EXIT
exit "$status"
