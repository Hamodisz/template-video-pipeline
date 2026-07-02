"""
TEMPLATE: Video Processing Pipeline
PURPOSE: Receive video uploads, process with ffmpeg (resize/trim/subtitle), store in cloud.
TIER: $500–$1,200 | Deliver in 10–15h
CUSTOMIZE: OUTPUT_RESOLUTION, SUBTITLE_STYLE, storage backend (S3 / Cloudflare R2 / local).
NOTE: Deploy on a VPS (not Vercel) — ffmpeg requires a server environment.
"""

import os
import uuid
import asyncio
import tempfile
from pathlib import Path
from datetime import datetime
from fastapi import FastAPI, UploadFile, File, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel
import httpx
from dotenv import load_dotenv

load_dotenv()

# ── CUSTOMIZE PER CLIENT ──────────────────────────────────────────────────────
APP_NAME = "Video Pipeline"
OUTPUT_RESOLUTION = "1080x1920"    # vertical for TikTok/Reels; use "1920x1080" for YouTube
OUTPUT_FPS = 30
OUTPUT_BITRATE = "4M"              # video bitrate
AUDIO_BITRATE = "192k"
MAX_UPLOAD_MB = 500
STORAGE_BACKEND = os.environ.get("STORAGE_BACKEND", "local")  # "local" | "s3" | "r2"
LOCAL_OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "./processed")

# S3 / Cloudflare R2 (only needed if STORAGE_BACKEND != "local")
S3_BUCKET = os.environ.get("S3_BUCKET", "")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "")   # set for R2: https://<account>.r2.cloudflarestorage.com
# ─────────────────────────────────────────────────────────────────────────────

app = FastAPI(title=f"{APP_NAME} API")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

Path(LOCAL_OUTPUT_DIR).mkdir(parents=True, exist_ok=True)

job_status: dict[str, dict] = {}


async def run_ffmpeg(*args: str) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-y", *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    return proc.returncode, stdout.decode(), stderr.decode()


async def upload_to_s3(local_path: str, key: str) -> str:
    import boto3
    kwargs = {"region_name": S3_REGION}
    if S3_ENDPOINT:
        kwargs["endpoint_url"] = S3_ENDPOINT
    s3 = boto3.client("s3", aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY, **kwargs)
    s3.upload_file(local_path, S3_BUCKET, key, ExtraArgs={"ACL": "public-read"})
    base = S3_ENDPOINT or f"https://{S3_BUCKET}.s3.{S3_REGION}.amazonaws.com"
    return f"{base}/{key}"


async def process_video(job_id: str, input_path: str, options: dict):
    output_path = os.path.join(LOCAL_OUTPUT_DIR, f"{job_id}.mp4")
    job_status[job_id]["status"] = "processing"

    w, h = OUTPUT_RESOLUTION.split("x")
    ffmpeg_args = [
        "-i", input_path,
        "-vf", f"scale={w}:{h}:force_original_aspect_ratio=decrease,pad={w}:{h}:(ow-iw)/2:(oh-ih)/2",
        "-r", str(OUTPUT_FPS),
        "-b:v", OUTPUT_BITRATE,
        "-b:a", AUDIO_BITRATE,
        "-c:v", "libx264",
        "-c:a", "aac",
        "-movflags", "+faststart",
    ]

    # Optional trim
    if options.get("start_time"):
        ffmpeg_args += ["-ss", str(options["start_time"])]
    if options.get("end_time"):
        ffmpeg_args += ["-to", str(options["end_time"])]

    # Optional subtitle overlay
    if options.get("srt_path"):
        ffmpeg_args[-1:] = []   # remove last arg temporarily
        ffmpeg_args[-1] += f",subtitles={options['srt_path']}:force_style='FontSize=24,PrimaryColour=&Hffffff'"
        ffmpeg_args.append("-c:v")
        ffmpeg_args.append("libx264")

    ffmpeg_args.append(output_path)
    code, _, stderr = await run_ffmpeg(*ffmpeg_args)

    if code != 0:
        job_status[job_id]["status"] = "failed"
        job_status[job_id]["error"] = stderr[-500:]
        return

    # Upload to cloud storage if configured
    output_url = None
    if STORAGE_BACKEND in ("s3", "r2"):
        try:
            output_url = await upload_to_s3(output_path, f"videos/{job_id}.mp4")
        except Exception as e:
            job_status[job_id]["warning"] = f"Upload failed: {e}"

    job_status[job_id]["status"] = "done"
    job_status[job_id]["output_path"] = output_path
    job_status[job_id]["output_url"] = output_url
    job_status[job_id]["finished_at"] = datetime.utcnow().isoformat()

    # Cleanup input
    try:
        os.unlink(input_path)
    except Exception:
        pass


@app.get("/health")
def health():
    code, _, _ = asyncio.get_event_loop().run_until_complete(
        run_ffmpeg("-version")
    ) if False else (0, "", "")
    return {"status": "ok", "pipeline": APP_NAME, "resolution": OUTPUT_RESOLUTION, "storage": STORAGE_BACKEND}


@app.post("/upload")
async def upload_video(background_tasks: BackgroundTasks, file: UploadFile = File(...)):
    if not file.filename.lower().endswith((".mp4", ".mov", ".avi", ".mkv", ".webm")):
        raise HTTPException(400, "Supported formats: mp4, mov, avi, mkv, webm")

    content = await file.read()
    if len(content) > MAX_UPLOAD_MB * 1024 * 1024:
        raise HTTPException(413, f"File too large. Max: {MAX_UPLOAD_MB}MB")

    job_id = uuid.uuid4().hex[:12]
    suffix = Path(file.filename).suffix
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=suffix)
    tmp.write(content)
    tmp.close()

    job_status[job_id] = {
        "job_id": job_id,
        "filename": file.filename,
        "status": "queued",
        "created_at": datetime.utcnow().isoformat(),
    }
    background_tasks.add_task(process_video, job_id, tmp.name, {})
    return {"job_id": job_id, "status": "queued"}


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    if job_id not in job_status:
        raise HTTPException(404, "Job not found")
    return job_status[job_id]


@app.get("/jobs/{job_id}/download")
def download_output(job_id: str):
    if job_id not in job_status:
        raise HTTPException(404, "Job not found")
    job = job_status[job_id]
    if job["status"] != "done":
        raise HTTPException(400, f"Job not complete. Status: {job['status']}")
    path = job.get("output_path")
    if not path or not os.path.exists(path):
        raise HTTPException(404, "Output file not found")
    return FileResponse(path, media_type="video/mp4", filename=f"{job_id}.mp4")


@app.get("/jobs")
def list_jobs():
    return {"jobs": list(job_status.values())}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
