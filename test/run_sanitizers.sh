#!/usr/bin/env bash
# 第 23 关：单独构建检测版，保留已有 Debug 和 Release 配置。
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.local/bin:$PATH"
export LD_LIBRARY_PATH="$HOME/.local/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
prefix="$HOME/.local/opt/cpp-mprpc-clang14/usr"
if [[ -x "$prefix/lib/llvm-14/bin/clang++" ]]; then
    export PATH="$prefix/lib/llvm-14/bin:$PATH"
    export LD_LIBRARY_PATH="$prefix/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi
compiler=$(command -v clang++) || { echo "需要 clang++ 和对应的 sanitizer 运行库" >&2; exit 1; }
if symbolizer=$(command -v llvm-symbolizer); then
    export ASAN_SYMBOLIZER_PATH="$symbolizer" UBSAN_SYMBOLIZER_PATH="$symbolizer"
fi
export ASAN_OPTIONS=detect_leaks=1:halt_on_error=1
export UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1

# 本机 Clang 14 的 ASan 在 PIE 空程序上也会偶发启动失败，仅检测版使用非 PIE。
build=build/sanitize-clang14
cmake -S . -B "$build" -DCMAKE_CXX_COMPILER="$compiler" -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_FLAGS_DEBUG="-g -O1 -fno-omit-frame-pointer -fno-pie -fsanitize=address,undefined -fno-sanitize-recover=all" \
    -DCMAKE_EXE_LINKER_FLAGS="-no-pie -fsanitize=address,undefined"
cmake --build "$build" -j 6
ctest --test-dir "$build" --output-on-failure "$@"
