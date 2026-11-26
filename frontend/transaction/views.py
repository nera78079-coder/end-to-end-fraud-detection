
from django.shortcuts import render
from django.http import HttpRequest, HttpResponse
from asgiref.sync import sync_to_async
from .kafka_producer_frontend import producer_frontend
import httpx
import os

API_URL = os.getenv("API_BASE_URL", "http://backend:8000")


async def index(request: HttpRequest) -> HttpResponse:

    data = {"result": ""}

    if request.method == "POST":

        # Send transaction to Kafka
        await sync_to_async(producer_frontend)(request)

        data["status"] = "Message sent to Kafka"

        # Communicate with FastAPI
        async with httpx.AsyncClient(timeout=30) as client:

            response = await client.get(
                f"{API_URL}/check/transaction",
                params={"service": "django"}
            )

            response.raise_for_status()
            data = response.json()

    return render(request, "home.html", {"data": data})
