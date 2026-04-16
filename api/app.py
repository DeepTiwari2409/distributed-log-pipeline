from flask import Flask, jsonify
from shared.config import Config
from shared.init_db import init_db
from shared.logging import get_logger
from api.routes.anomalies import anomalies_bp
from api.routes.invalid_events import invalid_events_bp
from api.routes.alerts import alerts_bp
from api.routes.archive_batches import archive_batches_bp

logger = get_logger("api")

app = Flask(__name__)
app.register_blueprint(anomalies_bp)
app.register_blueprint(invalid_events_bp)
app.register_blueprint(alerts_bp)
app.register_blueprint(archive_batches_bp)


@app.get("/health")
def health():
    return jsonify(
        {
            "status": "ok",
            "service": "api",
            "environment": Config.APP_ENV,
        }
    ), 200


@app.get("/")
def root():
    return jsonify({"message": "Distributed Log Pipeline API is running"}), 200


if __name__ == "__main__":
    logger.info("Initializing database")
    init_db()

    logger.info("Starting API service")
    app.run(host=Config.API_HOST, port=Config.API_PORT)