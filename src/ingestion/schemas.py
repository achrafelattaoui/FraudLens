"""Schémas de validation des messages de transactions pour FraudLens.

Définit le schéma Pydantic garantissant la conformité des événements
produits vers Apache Kafka à partir du jeu de données PaySim.
"""

from datetime import datetime, timezone
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field, field_validator


class TransactionType(str, Enum):
    """Types de transactions supportés dans PaySim."""
    CASH_IN = "CASH_IN"
    CASH_OUT = "CASH_OUT"
    DEBIT = "DEBIT"
    PAYMENT = "PAYMENT"
    TRANSFER = "TRANSFER"


class TransactionSchema(BaseModel):
    """Schéma Pydantic d'un message transactionnel FraudLens publié dans Kafka.

    Champs PaySim originaux enrichis d'un identifiant reproductible
    et d'un horodatage d'émission.
    """

    # Identifiant unique basé sur la ligne du CSV d'origine (reproductibilité)
    transaction_id: int = Field(
        ...,
        description="Numéro de ligne du fichier CSV source pour traçabilité et reproductibilité"
    )

    # Horodatage d'émission dans Kafka (ISO 8601)
    produced_at: str = Field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat(),
        description="Horodatage ISO 8601 de l'émission du message par le producteur"
    )

    # Unité de temps PaySim (1 step correspond à 1 heure de simulation)
    step: int = Field(..., ge=1, description="Étape temporelle PaySim (1 step = 1 heure)")

    # Type d'opération bancaire (strictement restreint aux types PaySim connus)
    type: TransactionType = Field(..., description="Type d'opération financière")

    # Montant de la transaction (doit être strictement positif ou nul)
    amount: float = Field(..., ge=0.0, description="Montant de la transaction (doit être >= 0)")

    # Identifiant du compte émetteur
    nameOrig: str = Field(..., min_length=1, description="Identifiant du compte client émetteur")

    # Solde du compte émetteur avant la transaction
    oldbalanceOrg: float = Field(..., description="Solde initial du compte émetteur")

    # Nouveau solde du compte émetteur après la transaction
    newbalanceOrig: float = Field(..., description="Nouveau solde du compte émetteur")

    # Identifiant du compte destinataire
    nameDest: str = Field(..., min_length=1, description="Identifiant du compte ou marchand destinataire")

    # Solde du compte destinataire avant la transaction
    oldbalanceDest: float = Field(..., description="Solde initial du compte destinataire")

    # Nouveau solde du compte destinataire après la transaction
    newbalanceDest: float = Field(..., description="Nouveau solde du compte destinataire")

    # =========================================================================
    # RÈGLE D'OR MLOPS / SÉCURITÉ :
    # Le champ 'isFraud' est transporté dans le message UNIQUEMENT pour la
    # simulation différée de la vérité terrain (ground truth) et l'alimentation
    # ultérieure du verdict analyste lors des tests d'intégration.
    #
    # Ce champ ne doit JAMAIS, SOUS AUCUN PRÉTEXTE, être utilisé comme variable
    # d'entrée (feature) lors de l'inférence ou du feature engineering en streaming,
    # car cela constituerait une fuite directe de la variable cible (data leakage).
    # =========================================================================
    isFraud: int = Field(
        ...,
        ge=0,
        le=1,
        description="Vérité terrain (0=Légitime, 1=Fraude) - STRICTEMENT RÉSERVÉ à la simulation du verdict analyste"
    )

    # Champ facultatif présent dans PaySim (flag heuristique règles d'affaires pour transferts > 200k)
    isFlaggedFraud: Optional[int] = Field(
        default=0,
        description="Indicateur métier heuristique PaySim d'origine"
    )

    @field_validator("amount")
    @classmethod
    def validate_positive_amount(cls, value: float) -> float:
        """Vérifie formellement que le montant n'est pas négatif."""
        if value < 0:
            raise ValueError(f"Le montant de la transaction ne peut pas être négatif : {value}")
        return value

    model_config = {
        "json_schema_extra": {
            "example": {
                "transaction_id": 1,
                "produced_at": "2026-11-15T13:30:00Z",
                "step": 1,
                "type": "PAYMENT",
                "amount": 9839.64,
                "nameOrig": "C1231006815",
                "oldbalanceOrg": 170136.0,
                "newbalanceOrig": 160296.36,
                "nameDest": "M1979787155",
                "oldbalanceDest": 0.0,
                "newbalanceDest": 0.0,
                "isFraud": 0,
                "isFlaggedFraud": 0
            }
        }
    }

