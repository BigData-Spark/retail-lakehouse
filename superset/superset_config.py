# Configuration Superset - aucun secret en dur : tout vient des variables d'environnement.
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)
# Pas d'inscription libre, pas de CSRF desactive, pas d'upload de fichiers (limite les fuites de donnees)
AUTH_USER_REGISTRATION = False
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False          # reseau local uniquement (127.0.0.1)
