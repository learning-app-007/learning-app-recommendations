# Learning App – Recommendation Service

Microservice responsible for generating personalized learning recommendations based on user interests and preferences.

The service communicates asynchronously with the Users microservice through Apache Kafka using the CloudEvents specification.

## Installation

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Currently just KafkaConsumer in adapters/ as per clean architecture.
Missing domain/ (recommendation entity definitions), usecases/ (recommendation generation) and web/ (REST API) layers
