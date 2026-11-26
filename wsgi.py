"""gunicorn entry point: ``wsgi:app``."""

from app.server import create_app

app = create_app()

if __name__ == "__main__":
    # Local development only; Docker uses gunicorn.
    app.run(host="127.0.0.1", port=8000, threaded=True)
