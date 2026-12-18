
import hashlib
import os
import re
from typing import Optional

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


def obter_db_config() -> dict:
    
    user = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")
    if not user or password is None:
        raise EnvironmentError(
            
            
        )
    return {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": int(os.getenv("DB_PORT", "3306")),
        "user": user,
        "password": password,
        "database": os.getenv("DB_NAME", "Vendas"),
        "charset": "utf8mb4",
    }


def obter_salt_cpf() -> str:
    
    salt = os.getenv("CPF_HASH_SALT")
    if not salt:
        raise EnvironmentError(
            "Variável de ambiente CPF_HASH_SALT não definida. "
            "Defina um salt secreto para pseudonimização em conformidade com a LGPD."
        )
    return salt


def obter_caminhos() -> dict:
    
    bronze_base = os.getenv("BRONZE_BASE_DIR", r"C:\DataPrograms\RawData\snippets")
    silver_base = os.getenv("SILVER_BASE_DIR", r"C:\DataPrograms\RawData\data")
    return {
        "bronze_produtos": os.path.join(bronze_base, "BcodeSample"),
        "bronze_compras": os.path.join(bronze_base, "Purchase"),
        "silver_produtos": os.path.join(silver_base, "silver_produtos"),
        "silver_compras": os.path.join(silver_base, "silver_compras"),
    }


def normalizar_cpf(cpf_bruto: Optional[str]) -> Optional[str]:
    
    if cpf_bruto is None:
        return None
    texto = str(cpf_bruto).strip()
    if not texto or texto.lower() in {"nao inserido", "não inserido", "none", "nan", "null"}:
        return None
    digitos = re.sub(r"\D", "", texto)
    if len(digitos) == 11:
        return digitos
    return None


def ja_pseudonimizado(valor: Optional[str]) -> bool:
    
    if not valor:
        return False
    return bool(re.fullmatch(r"[0-9a-fA-F]{64}", str(valor).strip()))


def pseudonimizar_cpf(cpf_bruto: Optional[str], salt: Optional[str] = None) -> Optional[str]:
    
    if cpf_bruto is None:
        return None
    texto = str(cpf_bruto).strip()
    if ja_pseudonimizado(texto):
        return texto.lower()
    digitos = normalizar_cpf(texto)
    if not digitos:
        return None
    salt_efetivo = salt if salt is not None else obter_salt_cpf()
    return hashlib.sha256(f"{salt_efetivo}{digitos}".encode("utf-8")).hexdigest()


def mascarar_cpf_cupom(cpf_bruto: Optional[str]) -> str:
    
    digitos = normalizar_cpf(cpf_bruto)
    if not digitos:
        return "Nao inserido"
    return f"***.***.***-{digitos[-2:]}"
