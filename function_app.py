# Add at top of function_app.py

import azure.functions as func
import json
import requests
from datetime import datetime, timezone

app = func.FunctionApp(http_auth_level=func.AuthLevel.ANONYMOUS)

# Dutch weather station locations (KNMI coordinates)
STATIONS = {
    "06260": {"city": "De Bilt", "lat": 52.10, "lon": 5.18},
    "06240": {"city": "Amsterdam", "lat": 52.32, "lon": 4.79},
    "06344": {"city": "Rotterdam", "lat": 51.96, "lon": 4.45},
    "06380": {"city": "Maastricht", "lat": 50.91, "lon": 5.77},
    "06270": {"city": "Leeuwarden", "lat": 53.22, "lon": 5.75},
}

@app.route(route="health")
def health(req: func.HttpRequest) -> func.HttpResponse:
    """Health check - verifies API connectivity before pipeline runs."""
    max_retries = 3
    last_error = None
    
    for attempt in range(max_retries):
        try:
            # Test connection to Open-Meteo API
            test_station = list(STATIONS.values())[0]  # De Bilt
            response = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={"latitude": test_station["lat"], "longitude": test_station["lon"], "current": "temperature_2m"},
                timeout=15  # Increased timeout for cold starts
            )
            response.raise_for_status()
            return func.HttpResponse(
                json.dumps({"status": "healthy", "api_connection": "OK", "test_station": test_station["city"]}),
                mimetype="application/json"
            )
        except Exception as e:
            last_error = str(e)
            if attempt < max_retries - 1:
                import time
                time.sleep(2)  # Wait before retry
    
    return func.HttpResponse(
        json.dumps({"status": "unhealthy", "error": last_error}),
        status_code=503, mimetype="application/json"
    )

# Purpose:
# • Verifies API is reachable before pipeline runs
# • ADF uses this to decide if pipeline should proceed
# • Returns 503 if API is down (fails the pipeline step)

@app.route(route="fetch_all")
@app.blob_output(
    arg_name="outputBlob",
    path="weather-data/{datetime:yyyy-MM-dd}/{datetime:HH-mm-ss}.json",
    connection="AzureWebJobsStorage"
)
def fetch_all(req: func.HttpRequest, outputBlob: func.Out[str]) -> func.HttpResponse:
    """Fetch weather for all stations and save to blob storage."""
    results = {}
    
    for station_id, info in STATIONS.items():
        try:
            response = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": info["lat"],
                    "longitude": info["lon"],
                    "current": "temperature_2m,relative_humidity_2m,wind_speed_10m"
                },
                timeout=30
            )
            data = response.json().get("current", {})
            results[station_id] = {
                "city": info["city"],
                "temperature_celsius": data.get("temperature_2m"),
                "humidity_percent": data.get("relative_humidity_2m"),
                "wind_speed_kmh": data.get("wind_speed_10m"),
                "timestamp": datetime.now(timezone.utc).isoformat()
            }
        except Exception as e:
            results[station_id] = {"city": info["city"], "error": str(e)}
    
    # Save to blob storage
    output_data = {"timestamp": datetime.now(timezone.utc).isoformat(), "stations": results}
    outputBlob.set(json.dumps(output_data, indent=2))
    
    return func.HttpResponse(
        json.dumps({"status": "success", "saved_to": "weather-data container", "stations": results}),
        mimetype="application/json"
    )
@app.route(route="daily_summary")
@app.blob_output(
    arg_name="summaryBlob",
    path="weather-summaries/{datetime:yyyy-MM-dd}.json",
    connection="AzureWebJobsStorage"
)


def daily_summary(req: func.HttpRequest, summaryBlob: func.Out[str]) -> func.HttpResponse:
    """Generate daily summary statistics and save to blob storage."""
    temps = []
    
    for station_id, info in STATIONS.items():
        try:
            response = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": info["lat"],
                    "longitude": info["lon"],
                    "current": "temperature_2m"
                },
                timeout=30
            )
            temp = response.json().get("current", {}).get("temperature_2m")
            if temp is not None:
                temps.append(temp)
        except:
            pass
    
    summary = {
        "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "stations_count": len(temps),
        "avg_temp": round(sum(temps) / len(temps), 1) if temps else None,
        "min_temp": min(temps) if temps else None,
        "max_temp": max(temps) if temps else None,
    }
    
    # Save to blob storage
    summaryBlob.set(json.dumps(summary, indent=2))
    
    return func.HttpResponse(
        json.dumps({"status": "success", "saved_to": "weather-summaries container", "summary": summary}),
        mimetype="application/json"
    )
