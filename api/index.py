"""Vercel entry point. Docker and Kubernetes use app.main:create_app directly."""
from app.main import create_app

app = create_app()
