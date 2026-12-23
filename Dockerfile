FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Tehran

# کپی مستقیم باینری رسمی Deno برای حل چالش‌های جاوااسکریپتی یوتیوب (yt-dlp EJS)
COPY --from=denoland/deno:bin /deno /usr/local/bin/deno

WORKDIR /app

COPY requirements.txt .

# نصب وابستگی‌ها و حذف فوری ابزارهای کامپایل پس از نصب cryptg برای سبک ماندن ایمیج
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    tzdata \
    gcc \
    python3-dev \
    libssl-dev \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime \
    && echo $TZ > /etc/timezone \
    && pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt \
    && python -c "import cryptg; print('cryptg ok')" \
    && apt-get purge -y --auto-remove gcc python3-dev libssl-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && deno --version \
    && ffmpeg -version | head -n 1

COPY main.py .
RUN mkdir -p /tmp/octa_mtproto

EXPOSE 8080

CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8080} --workers 1 --proxy-headers --forwarded-allow-ips='*'"]
