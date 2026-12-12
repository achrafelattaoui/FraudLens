"""Module de pseudonymisation sécurisée conforme RGPD pour FraudLens.

Fournit le hachage cryptographique déterministe HMAC-SHA256 pour masquer
les identifiants clients (nameOrig, nameDest). La clé secrète est lue depuis
l'environnement et n'est JAMAIS exposée ni journalisée.
"""

import hashlib
import hmac
import os
from typing import Optional


def get_hmac_secret_key() -> bytes:
    """Récupère la clé secrète HMAC depuis l'environnement système.

    RÈGLE DE SÉCURITÉ ABSOLUE :
    La clé n'est JAMAIS affichée (ni print, ni logger, ni message d'exception).
    En cas d'absence ou de valeur vide, une exception explicite est levée.
    """
    secret = os.getenv("HMAC_SECRET_KEY")
    if not secret or len(secret.strip()) == 0:
        raise ValueError(
            "ERREUR DE CONFORMITÉ RGPD : La variable d'environnement 'HMAC_SECRET_KEY' "
            "est introuvable ou vide. La pseudonymisation ne peut pas s'exécuter."
        )
    return secret.strip().encode("utf-8")


def pseudonymize_identifier(
    identifier: Optional[str],
    secret_key: Optional[bytes] = None,
) -> Optional[str]:
    """Applique un HMAC-SHA256 déterministe sur un identifiant client ou marchand.

    Args:
        identifier: L'identifiant en clair (ex: 'C1231006815', 'M1979787155')
        secret_key: Clé secrète binaire optionnelle (si omise, lue via get_hmac_secret_key)

    Returns:
        Empreinte hexadécimale de 64 caractères ou None si l'entrée est nulle.
    """
    if identifier is None:
        return None

    str_val = str(identifier).strip()
    if not str_val:
        return None

    key = secret_key if secret_key is not None else get_hmac_secret_key()
    return hmac.new(key, str_val.encode("utf-8"), hashlib.sha256).hexdigest()

