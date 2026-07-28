FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# mini-racer 是原生 V8 绑定，.so 的文件名在不同架构/wheel 版本间不一致
# (amd64 与 arm64 尤其容易不同)。先直接验证能不能用，不行再按需重命名，
# 最后把结论明确打到构建日志里 —— 装不上不致命 (同花顺行业排名会降级，
# 其余数据源不受影响)，但必须让人在构建日志里看得见。
RUN python - <<'PY'
import os, shutil, sys

def works():
    try:
        import importlib, py_mini_racer
        importlib.reload(py_mini_racer)
        return py_mini_racer.MiniRacer().eval("1+1") == 2
    except Exception as e:
        print(f"  mini-racer 自检失败: {type(e).__name__}: {e}")
        return False

if works():
    print("✓ mini-racer 可用 (无需修补)")
    sys.exit(0)

try:
    import py_mini_racer
    pkg_dir = py_mini_racer.__path__[0]
except Exception:
    import importlib.util
    spec = importlib.util.find_spec("py_mini_racer")
    pkg_dir = os.path.dirname(spec.origin) if spec and spec.origin else None

target = os.path.join(pkg_dir, "libmini_racer.glibc.so") if pkg_dir else None
if target and not os.path.exists(target):
    # 确定性地挑选: 排除目标名本身，按文件名排序而不是依赖 listdir 顺序
    candidates = sorted(
        f for f in os.listdir(pkg_dir)
        if f.endswith(".so") and f != "libmini_racer.glibc.so"
    )
    if candidates:
        shutil.copy(os.path.join(pkg_dir, candidates[0]), target)
        print(f"  已修补: {candidates[0]} -> libmini_racer.glibc.so")

print("✓ mini-racer 可用 (已修补)" if works()
      else f"✗ mini-racer 不可用 ({os.uname().machine}) — 同花顺行业排名将降级，其余功能正常")
PY

COPY . .

EXPOSE 7860
CMD ["python", "-u", "app.py"]
