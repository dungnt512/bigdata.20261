import os
from urllib.parse import quote_plus

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://" + quote_plus(os.environ["PGUSER"]) + ":" +
    quote_plus(os.environ["PGPASSWORD"]) + "@postgres:5432/superset")
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True}
WTF_CSRF_ENABLED = True
