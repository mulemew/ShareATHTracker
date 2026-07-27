FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install --no-cache-dir mini-racer && \
    python -c "import os, shutil, mini_racer, py_mini_racer; \
    src = [os.path.join(mini_racer.__path__[0], f) for f in os.listdir(mini_racer.__path__[0]) if f.endswith('.so')][0]; \
    dst = os.path.join(py_mini_racer.__path__[0], 'libmini_racer.glibc.so'); \
    shutil.copy(src, dst)"
    
COPY . .

EXPOSE 7860
CMD ["python", "app.py"]
