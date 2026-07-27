FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN python -m pip install --no-cache-dir mini-racer && \
    python -c "import os, shutil, py_mini_racer; \
    p = py_mini_racer.__path__[0]; \
    so = [os.path.join(p, f) for f in os.listdir(p) if f.endswith('.so')][0]; \
    shutil.copy(so, os.path.join(p, 'libmini_racer.glibc.so'))"
    
COPY . .

EXPOSE 7860
CMD ["python", "app.py"]
