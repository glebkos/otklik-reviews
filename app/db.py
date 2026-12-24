"""В локальном стенде транзакции требуют инициализированного набора реплик."""
import os
from pymongo import MongoClient

URI = os.getenv("MONGO_URL", "mongodb://mongo:27017/?replicaSet=rs0")
client = MongoClient(URI, serverSelectionTimeoutMS=5000, tz_aware=True, connect=False)
db = client[os.getenv("MONGO_DB", "a5")]


def init_db():
    db.reviews.create_index([("product_id", 1), ("created_at", -1)])
    db.reviews.create_index([("user_id", 1), ("request_key", 1)],
                            unique=True, partialFilterExpression={"request_key": {"$exists": True}})
    db.votes.create_index([("review_id", 1), ("user_id", 1)], unique=True)
    db.outbox.create_index("version")
