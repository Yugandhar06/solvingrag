"""
Live Wealth & Compliance Sentinel - FINAL WORKING VERSION
Correct Pathway API usage - no more errors!
"""

import os
import json
import logging
import time
from typing import Optional, Dict, Any
from datetime import datetime

import pathway as pw

# ------------------------------------------------------
# Logging
# ------------------------------------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ------------------------------------------------------
# Compliance Sentinel - WORKING VERSION
# ------------------------------------------------------
class ComplianceSentinel:
    def __init__(
        self,
        gdrive_credentials_path: str,
        gdrive_folder_id: str,
        redis_host: str = "redis",
        redis_port: int = 6379,
    ):
        self.gdrive_credentials_path = gdrive_credentials_path
        self.gdrive_folder_id = gdrive_folder_id
        self.redis_host = redis_host
        self.redis_port = redis_port

    # --------------------------------------------------
    # Market Stream (CSV-based)
    # --------------------------------------------------
    def setup_market_stream(self) -> pw.Table:
        logger.info("📈 Setting up CSV market data stream")
        return pw.io.fs.read(
            path="/app/data/market_stream.csv",
            format="csv",
            mode="streaming",
            schema=pw.schema_from_dict({
                "symbol": str,
                "change_pct": float,
            }),
        )

    # --------------------------------------------------
    # Detect Violations
    # --------------------------------------------------
    def detect_violations(self, market: pw.Table) -> pw.Table:
        """Detect volatility violations"""
        logger.info("🔍 Configuring violation detection")
        
        def create_alert(symbol: str, change_pct: float) -> str:
            """Create alert JSON string if threshold exceeded"""
            if abs(change_pct) > 15:
                severity = "CRITICAL" if abs(change_pct) > 20 else "HIGH"
                alert = {
                    "alert_id": f"VOL_{symbol}_{int(time.time())}",
                    "severity": severity,
                    "alert_type": "VOLATILITY_BREACH",
                    "message": f"{symbol} moved {change_pct:.2f}% - exceeds 15% threshold",
                    "affected_assets": [symbol],
                    "symbol": symbol,
                    "change_pct": change_pct,
                    "timestamp": datetime.utcnow().isoformat(),
                }
                return json.dumps(alert)
            return ""
        
        # Create alert column
        with_alerts = market.select(
            symbol=pw.this.symbol,
            change_pct=pw.this.change_pct,
            alert_json=pw.apply(create_alert, pw.this.symbol, pw.this.change_pct)
        )
        
        # Filter only violations (non-empty alert_json)
        return with_alerts.filter(pw.this.alert_json != "")

    # --------------------------------------------------
    # Output to CSV (for debugging)
    # --------------------------------------------------
    def write_alerts_to_csv(self, alerts: pw.Table):
        """Write alerts to output CSV file"""
        logger.info("📝 Configuring CSV output")
        
        pw.io.csv.write(
            alerts,
            "/app/data/alerts_output.csv"
        )

    # --------------------------------------------------
    # Console Output
    # --------------------------------------------------
    def setup_console_output(self, alerts: pw.Table):
        """Print alerts to console using Pathway's debug output"""
        logger.info("🖥️ Configuring console output")
        
        pw.io.null.write(
            alerts.select(
                output=pw.apply(
                    lambda s, c, a: logger.warning(
                        f"🚨 ALERT: {s} moved {c:+.2f}% | Alert: {a[:100]}..."
                    ),
                    pw.this.symbol,
                    pw.this.change_pct,
                    pw.this.alert_json
                )
            )
        )

    # --------------------------------------------------
    # Redis Publisher
    # --------------------------------------------------
    def setup_redis_publisher(self, alerts: pw.Table):
        """Publish alerts to Redis"""
        logger.info("📡 Configuring Redis publisher")
        
        import redis
        
        # Initialize Redis client once
        redis_client = redis.Redis(
            host=self.redis_host,
            port=self.redis_port,
            decode_responses=True,
        )
        
        def publish_to_redis(alert_json: str):
            try:
                if alert_json:
                    redis_client.publish("compliance_alerts", alert_json)
                    alert_data = json.loads(alert_json)
                    logger.info(f"✅ Published: {alert_data['alert_id']}")
            except Exception as e:
                logger.error(f"Redis publish error: {e}")
        
        pw.io.null.write(
            alerts.select(
                output=pw.apply(publish_to_redis, pw.this.alert_json)
            )
        )

    # --------------------------------------------------
    # MySQL Writer
    # --------------------------------------------------
    def setup_mysql_writer(self, alerts: pw.Table):
        """Save alerts to MySQL"""
        logger.info("💾 Configuring MySQL writer")
        
        import mysql.connector
        from mysql.connector import Error
        
        def save_to_mysql(alert_json: str):
            if not alert_json:
                return
            
            try:
                alert = json.loads(alert_json)
                
                conn = mysql.connector.connect(
                    host=os.getenv("MYSQL_HOST", "mysql"),
                    port=int(os.getenv("MYSQL_PORT", 3306)),
                    database=os.getenv("MYSQL_DB", "compliance_db"),
                    user=os.getenv("MYSQL_USER"),
                    password=os.getenv("MYSQL_PASSWORD"),
                    connection_timeout=5,
                )
                
                cursor = conn.cursor()
                cursor.execute(
                    """
                    INSERT INTO compliance_alerts 
                    (alert_id, severity, alert_type, message, affected_assets, timestamp)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE severity=VALUES(severity)
                    """,
                    (
                        alert["alert_id"],
                        alert["severity"],
                        alert["alert_type"],
                        alert["message"],
                        json.dumps(alert["affected_assets"]),
                        alert["timestamp"],
                    )
                )
                
                conn.commit()
                cursor.close()
                conn.close()
                
                logger.info(f"💾 Saved to MySQL: {alert['alert_id']}")
                
            except Error as e:
                logger.error(f"MySQL error: {e}")
            except json.JSONDecodeError as e:
                logger.error(f"JSON decode error: {e}")
            except Exception as e:
                logger.error(f"Unexpected error: {e}")
        
        pw.io.null.write(
            alerts.select(
                output=pw.apply(save_to_mysql, pw.this.alert_json)
            )
        )

    # --------------------------------------------------
    # Run Pipeline
    # --------------------------------------------------
    def run(self):
        """Main pipeline execution"""
        logger.info("🚀 Starting Compliance Sentinel pipeline")
        
        try:
            # Setup data source
            logger.info("📡 Setting up data sources...")
            market = self.setup_market_stream()
            
            # Detect violations
            logger.info("🔍 Setting up violation detection...")
            alerts = self.detect_violations(market)
            
            # Setup outputs
            logger.info("📤 Configuring outputs...")
            
            # 1. CSV output (for debugging)
            self.write_alerts_to_csv(alerts)
            
            # 2. Console output
            self.setup_console_output(alerts)
            
            # 3. Redis publisher
            self.setup_redis_publisher(alerts)
            
            # 4. MySQL writer
            self.setup_mysql_writer(alerts)
            
            logger.info("✅ Pipeline configured successfully")
            logger.info("📊 Starting Pathway execution...")
            logger.info("⏳ Monitoring market data for violations...")
            logger.info("💡 Threshold: >15% price change triggers alerts")
            
            # Run the pipeline
            pw.run()
            
        except Exception as e:
            logger.error(f"❌ Pipeline failed: {e}", exc_info=True)
            raise


# ------------------------------------------------------
# Entry Point
# ------------------------------------------------------
def main():
    logger.info("=" * 60)
    logger.info("🛡️  LIVE WEALTH & COMPLIANCE SENTINEL")
    logger.info("=" * 60)
    
    # Get configuration
    gdrive_folder = os.getenv("GDRIVE_FOLDER_ID")
    credentials = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    
    # Validate config
    if gdrive_folder and credentials and os.path.exists(credentials):
        logger.info("✓ Google Drive configuration found")
    else:
        logger.warning("⚠ Google Drive not configured")
    
    # Create and run sentinel
    try:
        sentinel = ComplianceSentinel(
            gdrive_credentials_path=credentials or "/app/credentials/google-credentials.json",
            gdrive_folder_id=gdrive_folder or "dummy",
            redis_host=os.getenv("REDIS_HOST", "redis"),
            redis_port=int(os.getenv("REDIS_PORT", 6379)),
        )
        
        sentinel.run()
        
    except KeyboardInterrupt:
        logger.info("\n👋 Shutting down gracefully...")
    except Exception as e:
        logger.error(f"💥 Fatal error: {e}", exc_info=True)
        raise


if __name__ == "__main__":
    main()