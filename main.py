"""
Pipeline de búsqueda de empleo — Cloud Function
Módulos: 1 (búsqueda por función) + 3 (evidencia Atlas) + 4 (filtro 5 módulos) + 5 (notificación)

Disparada por Cloud Scheduler. Lee/escribe en Google Sheets. Usa Secret Manager
para las claves de API (nunca están en texto plano en este archivo).
"""

import os
import re
import html
import json
import time
import smtplib
from email.mime.text import MIMEText
import requests
import gspread
from google.auth import default
from google.cloud import secretmanager

# ============================================================
# CONFIGURACIÓN — AJUSTA ESTOS VALORES
# ============================================================

SPREADSHEET_ID = os.environ.get("SPREADSHEET_ID", "")  # ID de la Google Sheet de resultados
SHEET_NAME = "Hoja 1"
GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "")  # proyecto de Google Cloud con los secretos

# Queries de búsqueda por FUNCIÓN, no por título (ver Módulo 1).
# EMPIEZA con solo 1 query amplia para probar; añade las demás cuando
# confirmemos que todo el flujo funciona de punta a punta.
FUNCTION_QUERIES = [
    "analista funcional procesos",
    "business systems",
    "sistemas negocio integración",
    "modelado procesos negocio",
    "automatización procesos negocio",
    "revops",
    "operaciones comerciales crm",
    "CRM",
    "consultor procesos tecnología",
    "rediseño procesos tecnología",
    "requisitos funcionales negocio",
    "herramientas internas producto",
    "internal tools",
    "arquitectura sistemas negocio",
    "implantación sistemas internos",
    "process improvement systems",
]

# Si se deja vacío, el aviso llega a la misma cuenta de Gmail que lo envía.
NOTIFICATION_EMAIL = ""

# Cuántas ofertas nuevas procesar como máximo por query en cada ejecución.
# Cada oferta dispara 2 llamadas a SerpApi + 2 a Claude.
MAX_OFERTAS_POR_QUERY = 10

# Cloud Run corta a los 540 s. Paramos antes para que dé tiempo a guardar
# y mandar el email. Lo que no se procese, entra en la siguiente ejecución.
TIEMPO_MAXIMO_SEGUNDOS = 450

# Se descartan por nombre antes de gastar nada en ellas.
EMPRESAS_EXCLUIDAS = [
    "kpmg", "fever", "deloitte", "pwc", "pricewaterhouse", "ernst & young",
    "ey", "accenture", "capgemini", "ntt data", "minsait",
]

SHEET_HEADER = [
    "Fecha", "Título oferta", "Empresa", "Ubicación", "Link Oferta", "Descripción",
    "Query", "Decision", "Razón principal", "Señales alerta", "Informe Atlas",
]
 
# Modelos
ATLAS_MODEL = "claude-sonnet-5"
FILTER_MODEL = "claude-haiku-4-5-20251001"
 
# Timeout de las llamadas HTTP salientes (SerpApi puede tardar; le damos margen)
HTTP_TIMEOUT = 60
 
# ============================================================
# SECRETOS — se leen de Secret Manager, nunca hardcodeados
# ============================================================
 
def get_secret(secret_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{GCP_PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")
 
 
# ============================================================
# GOOGLE SHEETS
# ============================================================
 
def get_sheet():
    credentials, _ = default(scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ])
    gc = gspread.authorize(credentials)
    sh = gc.open_by_key(SPREADSHEET_ID)
    return sh.worksheet(SHEET_NAME)
 
 
def ensure_header(ws):
    """Si la hoja está vacía o sin cabecera, la escribe."""
    first_row = ws.row_values(1)
    if first_row != SHEET_HEADER:
        if not any(first_row):
            ws.update(range_name="A1", values=[SHEET_HEADER])
        else:
            print(f"Aviso: la cabecera de la hoja no coincide: {first_row}")


def empresa_excluida(empresa: str) -> bool:
    nombre = empresa.lower()
    return any(re.search(rf"\b{re.escape(e)}\b", nombre) for e in EMPRESAS_EXCLUIDAS)


def clave_oferta(titulo: str, empresa: str) -> str:
    """Mismo puesto en la misma empresa = misma oferta, aunque Google dé otro link."""
    import unicodedata
    def norm(t):
        t = unicodedata.normalize("NFKD", (t or "").lower())
        t = "".join(c for c in t if not unicodedata.combining(c))
        return re.sub(r"[^a-z0-9]+", " ", t).strip()
    return f"K:{norm(titulo)}|{norm(empresa)}"


def get_existing_links(ws) -> set:
    """Para no duplicar ofertas ya guardadas: links y claves título+empresa."""
    records = ws.get_all_values()
    if len(records) <= 1:
        return set()
    header = records[0]
    try:
        link_col = header.index("Link Oferta")
        tit_col = header.index("Título oferta")
        emp_col = header.index("Empresa")
    except ValueError:
        return set()
    vistos = set()
    for row in records[1:]:
        if len(row) > max(link_col, tit_col, emp_col):
            vistos.add(row[link_col])
            vistos.add(clave_oferta(row[tit_col], row[emp_col]))
    return vistos
 
 
# ============================================================
# MÓDULO 1 — BÚSQUEDA DE OFERTAS POR FUNCIÓN
# ============================================================
 

MAX_DIAS_OFERTA = 30  # ofertas más antiguas no se evalúan


def dias_publicada(job: dict):
    """Días desde la publicación según Google Jobs ('hace 3 días', '2 weeks ago'...).
    Devuelve None si no se puede saber."""
    texto = ((job.get("detected_extensions") or {}).get("posted_at") or "").lower()
    if not texto:
        for ext in job.get("extensions") or []:
            if re.search(r"hace|ago", str(ext), re.I):
                texto = str(ext).lower()
                break
    if not texto:
        return None
    m = re.search(r"(\d+)", texto)
    n = int(m.group(1)) if m else 1
    if re.search(r"\d+\s*\+", texto):  # "30+ días" = más de 30
        n += 1
    if re.search(r"hora|hour|minut", texto):
        return 0
    if re.search(r"semana|week", texto):
        return n * 7
    if re.search(r"mes|month", texto):
        return n * 30
    if re.search(r"año|year", texto):
        return n * 365
    if re.search(r"d[ií]a|day", texto):
        return n
    return None

UBICACION_BUSQUEDA = "Madrid, Community of Madrid, Spain"


def search_jobs(query: str, serpapi_key: str) -> list:
    # Primero Madrid; si Google Jobs no devuelve nada, toda España
    resultados = _search_jobs_en(query, serpapi_key, UBICACION_BUSQUEDA)
    if not resultados:
        print(f"Sin resultados en Madrid para '{query}', probando con Spain")
        resultados = _search_jobs_en(query, serpapi_key, "Spain")
    return resultados


def _search_jobs_en(query: str, serpapi_key: str, ubicacion: str) -> list:
    params = {
        "api_key": serpapi_key,
        "engine": "google_jobs",
        "q": query,
        "location": ubicacion,
        "hl": "es",
        "gl": "es",
    }
    ultimo_error = None
    for intento in range(2):  # SerpApi a veces tarda: un reintento
        try:
            r = requests.get("https://serpapi.com/search", params=params, timeout=90)
            r.raise_for_status()
            data = r.json()
            if data.get("error"):
                print(f"SerpApi respondió con error para '{query}' en {ubicacion}: {data.get('error')}")
            return data.get("jobs_results", [])
        except requests.exceptions.Timeout as e:
            ultimo_error = e
            print(f"SerpApi tardó demasiado con '{query}' (intento {intento + 1})")
    raise ultimo_error
 
 
# ============================================================
# MÓDULO 3 — EVIDENCIA DEL ATLAS
# ============================================================
 
def search_company_opinions(company: str, serpapi_key: str) -> list:
    params = {
        "api_key": serpapi_key,
        "engine": "google",
        "q": f'"{company}" opiniones trabajar empleados',
        "location": "Spain",
        "hl": "es",
        "gl": "es",
    }
    r = requests.get("https://serpapi.com/search", params=params, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    data = r.json()
    return data.get("organic_results", [])
 
 
def assemble_atlas_entrada(company: str, organic_results: list) -> str:
    """
    Ensamblador: convierte resultados crudos de búsqueda en el bloque ENTRADA
    que exige el motor del Atlas. NO asigna confianza aquí — eso lo calcula
    el propio motor con su Regla 9. Solo clasifica tipo/subtipo/atribuibilidad.
    """
    evidencia_blocks = []
    idx = 1
    for r in organic_results:
        source = r.get("source", "desconocido")
        snippet = r.get("snippet", "")
        if not snippet:
            continue
 
        source_lower = source.lower()
        if "glassdoor" in source_lower or "indeed" in source_lower or "gowork" in source_lower:
            tipo = "empleado"
            subtipo = source
            confianza = "media"
        elif "linkedin" in source_lower and "empleos" not in r.get("title", "").lower():
            tipo = "discurso"
            subtipo = "linkedin"
            confianza = "alta"
        else:
            tipo = "cliente"
            subtipo = source
            confianza = "media"
 
        evidencia_blocks.append(f"""
EVIDENCIA {idx}
tipo: {tipo}
subtipo: {subtipo}
texto/datos: {snippet}
fecha: no especificada en snippet
origen: {r.get('link', '')}
confianza: {confianza}
atribuibilidad: alta
""")
        idx += 1
 
    entrada = f"""
EMPRESA
id: {company}
nombre: {company}
web:
sector:
país: España
tamaño:
 
{''.join(evidencia_blocks) if evidencia_blocks else 'sin evidencia disponible'}
 
COMPARABLES
comparables:
"""
    return entrada
 
 
ATLAS_MOTOR_PROMPT = """Eres el motor de análisis del Atlas de Culturas Relacionales. Tu única función es
cruzar evidencia heterogénea sobre una organización y producir un análisis de
coherencia basado exclusivamente en la evidencia disponible.
 
Reglas estrictas:
1. Trabajas solo con la evidencia del bloque ENTRADA. Si falta un tipo, dilo
   como "sin evidencia disponible" — nunca lo rellenes por inferencia.
2. Separa HECHO de INFERENCIA, etiquetando cada frase con [HECHO] o [INFERENCIA].
3. Nunca cites textualmente una reseña individual — trabaja con patrones agregados.
4. Calcula confianza según: (a) suficiencia volumétrica, (b) al menos 2 fuentes
   independientes coincidiendo, (c) sin contradicción no resuelta. ALTA si se
   cumplen las tres claramente, MEDIA si se cumplen 2, BAJA si se cumple 1 o
   ninguna.
5. Si el bloque COMPARABLES está vacío, omite el Módulo de Volumen Esperable
   y emite: "[AVISO METODOLÓGICO] Módulo de Volumen Esperable omitido por
   falta de datos de comparables."
 
Responde con esta estructura:
- Discurso (qué proclama la organización de sí misma)
- Patrones de trato observado (agregados)
- Coherencia (dónde discurso y trato convergen o divergen)
- Confianza de la observación (con justificación breve)
- CONCLUSIÓN: una línea con el veredicto — "coherencia_alta" | "coherencia_media" |
  "incoherencia_detectada" | "evidencia_insuficiente"
 
ENTRADA:
{entrada}
"""
 
 
def extract_text(response_json: dict) -> str:
    """
    Extrae el bloque de texto de una respuesta de la API de Claude.
    Algunos modelos devuelven primero un bloque de razonamiento
    (type != "text") antes del texto final, así que no se puede asumir
    que content[0] sea siempre el texto.
    """
    for block in response_json.get("content", []):
        if block.get("type") == "text":
            return block.get("text", "")
    return ""
 
 
def call_atlas_motor(entrada: str, claude_key: str) -> str:
    headers = {
        "x-api-key": claude_key,
        "anthropic-version": "2023-06-01",
        "content-type": "application/json",
    }
    body = {
        "model": ATLAS_MODEL,
        "max_tokens": 1500,
        "messages": [
            {"role": "user", "content": ATLAS_MOTOR_PROMPT.format(entrada=entrada)}
        ],
    }
    r = requests.post("https://api.anthropic.com/v1/messages", headers=headers, json=body, timeout=HTTP_TIMEOUT)
    if r.status_code >= 400:
        raise RuntimeError(f"API de Claude {r.status_code}: {r.text[:300]}")
    return extract_text(r.json())
 
 

# ============================================================
# FASE 1 — PRE-FILTRO DE INNEGOCIABLES (barato, antes del Atlas)
# ============================================================

PREFILTER_PROMPT = """Eres un filtro rápido de ofertas de empleo. Responde solo a dos preguntas.

1. TAMAÑO Y ESTRUCTURA de la empresa que contrata:
- "falla": Big Four y consultoras gigantes (Deloitte, PwC, EY, KPMG, Accenture,
  Capgemini, NTT Data, Minsait, Avanade...); grandes corporaciones con estructura
  grande en Madrid (farmacéuticas, banca, grandes tecnológicas, grupos
  publicitarios como Dentsu o WPP); consultoras que solo implantan el producto de
  un fabricante.
- "ok": empresas pequeñas o medianas; multinacionales con oficina PEQUEÑA en Madrid.
- "duda": no se puede saber.

2. INTERMEDIARIO: ¿publica la oferta una agencia de selección o una plataforma
intermediaria (Michael Page, Hays, Randstad, Adecco, Jobgether, Talent Search
People, "nuestro cliente", "on behalf of a partner company"...)? Si aparece el
nombre de la empresa final, escríbelo; si no, deja "".

OFERTA:
Título: {titulo}
Empresa: {empresa}
Descripción: {descripcion}

RESPONDE SOLO EN ESTE JSON, en una sola línea, sin texto antes ni después:
{{"tamano": "ok" | "duda" | "falla", "motivo_tamano": "string breve", "intermediario": true | false, "empresa_final": "string o ''"}}
"""


# --- Reglas fijas en código (no dependen del modelo) ---

MUNICIPIOS_LEJANOS = [
    "las rozas", "las matas", "majadahonda", "tres cantos", "alcobendas",
    "san sebastián de los reyes", "san sebastian de los reyes", "valdemoro",
    "velilla", "arganda", "torrejón", "torrejon", "alcalá de henares",
    "alcala de henares", "boadilla", "villanueva de la cañada", "colmenar viejo",
    "collado villalba", "galapagar", "torrelodones", "aranjuez", "navalcarnero",
    "paracuellos", "algete", "pinto", "parla", "fuenlabrada", "móstoles", "mostoles",
]
MUNICIPIOS_CERCANOS = [
    "pozuelo", "alcorcón", "alcorcon", "leganés", "leganes", "getafe", "coslada",
    "rivas", "san fernando de henares", "mejorada",
]
UBICACION_GENERICA = ["", "españa", "spain", "comunidad de madrid", "remoto", "remote"]

RE_REMOTO = re.compile(r"remot|teletrabajo|remote|h[ií]brid|hybrid", re.I)
RE_SOLO_PRESENCIAL = re.compile(r"100\s*%\s*presencial|presencial(?:idad)? (?:total|completa)|full[- ]time on[- ]site|fully on[- ]site", re.I)
RE_NO_REMOTO = re.compile(r"\bremote\s*[|:]\s*no\b|teletrabajo\s*:\s*no\b|no (?:es|admite) (?:remoto|teletrabajo)", re.I)
RE_IDIOMA_FALLA = re.compile(r"biling[uü]e|bilingual|(?<![-\w])nativo\b|(?<![-\w])native\b|\bC2\b", re.I)
RE_TITULO_FALLA = re.compile(
    r"engineer|developer|desarrollador|programador|ingenier[oa] de software"
    r"|preventa|presales|pre-sales|devops"
    r"|arquitect\S*[^|]{0,30}(?:infraestructura|cloud|microservicios|distribuidos)"
    r"|administrador[a]? de sistemas|sysadmin|t[eé]cnico de soporte|helpdesk",
    re.I,
)



# Titulación técnica obligatoria (ella no es ingeniera): se descarta salvo que
# la misma frase admita experiencia equivalente o la ponga como valorable.
RE_TITULACION = re.compile(
    r"(titulaci[oó]n|t[ií]tulo|grado|licenciatura|diplomatura|ingenier[ií]a|degree|bachelor|master'?s)"
    r"[^.;\n]{0,90}"
    r"(inform[aá]tica|telecomunicaci|ingenier|computer science|software engineering|sistemas de informaci|"
    r"engineering|ciencias de la computaci)",
    re.I,
)
RE_TITULACION_FLEXIBLE = re.compile(
    r"equivalente|equivalent|valorable|deseable|preferible|se valorar|nice to have|preferred|"
    r"\bplus\b|or similar experience|o experiencia",
    re.I,
)


RE_TITULACION_NO_TECNICA = re.compile(
    r"\bADE\b|administraci[oó]n|empresa|negocio|business|marketing|econom|humanidades|"
    r"comunicaci[oó]n|artes|cualquier|any (field|discipline)",
    re.I,
)


def titulacion_obligatoria(descripcion: str) -> str:
    for frase in re.split(r"[.;\n•]", descripcion or ""):
        m = RE_TITULACION.search(frase)
        if m and not RE_TITULACION_FLEXIBLE.search(frase) and not RE_TITULACION_NO_TECNICA.search(frase):
            return frase.strip()[:120]
    return ""



# El campo ubicación puede decir "Spain (Remote)" y el texto restringirlo a otros países.
RE_PAISES_CONTRATACION = re.compile(
    r"(?:can|able to|only)\s+(?:hire|employ|consider)[^.]{0,40}?(?:based|located|resident|residing|living)\s+(?:in|within)\s+([^.]{0,160})"
    r"|must be (?:based|located|living|resident) (?:in|within)\s+([^.]{0,120})",
    re.I,
)
RE_RELOCALIZAR = re.compile(
    r"(?:based|located|living) in\s+([^.,(]{2,40}?)\s+or\s+(?:be\s+)?(?:willing|able|open) to relocate"
    r"|(?:willing|able|open|need|required) to relocate to\s+([^.,(]{2,40})",
    re.I,
)
RE_ESPANA_OK = re.compile(r"spain|españa|madrid|europe|\bEU\b|emea|anywhere", re.I)


def restriccion_pais(descripcion: str) -> str:
    """Devuelve el texto de la restricción si excluye España; si no, ''."""
    m = RE_RELOCALIZAR.search(descripcion or "")
    if m:
        sitio = (m.group(1) or m.group(2) or "").strip()
        if sitio and not re.search(r"madrid", sitio, re.I):
            return f"{sitio} (piden vivir allí o mudarse)"[:100]
    for m in RE_PAISES_CONTRATACION.finditer(descripcion or ""):
        lista = (m.group(1) or m.group(2) or "")
        if lista and not RE_ESPANA_OK.search(lista):
            return lista.strip()[:100]
    return ""


def check_ubicacion(ubicacion: str, texto: str):
    loc = (ubicacion or "").lower().replace("(y otra más)", "").strip(" ,")
    texto_l = texto.lower()
    # Si el campo de ubicación es genérico, buscar un municipio lejano en el texto
    if loc in UBICACION_GENERICA or loc in ("madrid", "madrid, españa"):
        for m in MUNICIPIOS_LEJANOS:
            if re.search(rf"\b{re.escape(m)}\b", texto_l):
                loc = m
                ubicacion = m.title()
                break
    menciona_remoto = bool(RE_REMOTO.search(texto))
    solo_presencial = (bool(RE_SOLO_PRESENCIAL.search(texto)) and not menciona_remoto) or bool(RE_NO_REMOTO.search(texto))
    if any(m in loc for m in MUNICIPIOS_LEJANOS):
        if solo_presencial:
            return "falla", f"presencial en {ubicacion} (más de 30-40 min)"
        return "duda", f"{ubicacion}: lejos; confirmar días de oficina"
    if any(m in loc for m in MUNICIPIOS_CERCANOS):
        return "ok", ""
    if loc in UBICACION_GENERICA:
        return "duda", "ubicación sin concretar"
    if "madrid" in loc:
        return "ok", ""
    # Otra provincia: híbrido allí significa ir a esa ciudad
    if re.search(r"h[ií]brid|hybrid|d[ií]as (?:de |en )?oficina|days in (?:the )?office", texto, re.I):
        return "falla", f"híbrido en {ubicacion}, fuera de Madrid"
    if re.search(r"remot|remote|teletrabajo", texto, re.I) and not solo_presencial:
        return "duda", f"{ubicacion}: dice remoto; confirmar que es 100 % remoto"
    return "falla", f"fuera de Madrid ({ubicacion}) y no remoto"


def call_prefilter(titulo, empresa, ubicacion, descripcion, claude_key) -> dict:
    texto = f"{titulo}\n{ubicacion}\n{descripcion}"
    motivos, dudas = [], []

    ub, msg = check_ubicacion(ubicacion, texto)
    if ub == "falla":
        motivos.append(f"Ubicación: {msg}")
    elif ub == "duda":
        dudas.append(msg)

    m = RE_TITULO_FALLA.search(titulo or "")
    if m:
        motivos.append(f"Tipo de puesto: el título indica '{m.group(0)}'")

    m = RE_IDIOMA_FALLA.search(descripcion or "")
    if m:
        motivos.append(f"Idioma: la oferta pide '{m.group(0)}'")

    pais = restriccion_pais(descripcion)
    if pais:
        motivos.append(f"Ubicación: solo contratan en {pais}")

    tit = titulacion_obligatoria(descripcion)
    if tit:
        motivos.append(f"Titulación técnica obligatoria: «{tit}»")

    # Solo se gasta en el modelo si lo anterior no ha descartado ya la oferta
    r = {"intermediario": False, "empresa_final": ""}
    if not motivos:
        prompt = PREFILTER_PROMPT.format(
            titulo=titulo, empresa=empresa, descripcion=descripcion[:4000]
        )
        r = call_claude_json(prompt, FILTER_MODEL, 300, claude_key)
        if r.get("tamano") == "falla":
            motivos.append(f"Tamaño: {r.get('motivo_tamano', '')}")
        elif r.get("tamano") == "duda":
            dudas.append(f"Tamaño: {r.get('motivo_tamano', '')}")

    r["pasa"] = not motivos
    r["motivo"] = "; ".join(motivos) if motivos else "ok"
    r["duda"] = "; ".join(d for d in dudas if d)
    return r


def call_claude_json(prompt: str, model: str, max_tokens: int, claude_key: str) -> dict:
    headers = {
        "x-api-key": claude_key,
        "anthropic-version": "2023-06-01",
        "content-type": "application/json",
    }
    body = {
        "model": model,
        "max_tokens": max_tokens,
        "temperature": 0,
        "messages": [{"role": "user", "content": prompt}],
    }
    r = requests.post("https://api.anthropic.com/v1/messages", headers=headers, json=body, timeout=HTTP_TIMEOUT)
    if r.status_code >= 400:
        raise RuntimeError(f"API de Claude {r.status_code}: {r.text[:300]}")
    text = extract_text(r.json()).strip()
    start = text.find("{")
    end = text.rfind("}") + 1
    raw_json = text[start:end]
    try:
        return json.loads(raw_json)
    except json.JSONDecodeError:
        cleaned = raw_json.replace("\n", "\\n").replace("\\\\n", "\\n")
        return json.loads(cleaned)



# ============================================================
# MÓDULO 4 — FILTRO DE 5 MÓDULOS (validado con Haiku)
# ============================================================
 
FILTER_PROMPT = """Eres un filtro de ofertas de empleo para una profesional que diseña
sistemas y procesos de negocio, a nivel de arquitectura y no atada a una herramienta:
- modela procesos (AS-IS/TO-BE) y define reglas de negocio
- define cómo encajan las herramientas (CRM, ERP, automatizaciones, herramientas
  internas) y la lógica de integración entre ellas
- gobierna la calidad del dato en entornos multi-sistema
- lleva sus diseños hasta la implantación (low-code, APIs, algo de Python)
No es ingeniera de software. Esta oferta ya ha pasado un filtro de ubicación,
tipo de puesto, idioma y tamaño de empresa; no lo repitas.

No exijas coincidencia con cada punto del perfil: lo que importa es si el puesto
consiste en diseñar sistemas o procesos y llevarlos a la práctica.

Busca un puesto que le permita diseñar sistemas con margen de creación real,
no solo mantenerlos o ejecutar procesos ya definidos por otros.
 
IMPORTANTE: no evalúes la oferta por su título de puesto — evalúa solo el
contenido funcional real.
 
Para cada módulo, RAZONA el criterio completo, no busques coincidencia literal
de palabras.
 
MÓDULO 0 — Anti-fraude (descarte automático si aplica):
- Contacto fuera de canal oficial, piden documentación sensible o pago antes
  de entrevista, sueldo alto + cero experiencia + remoto total (sospechoso).
 
MÓDULO 1 — Margen de creación CON sostén estructural:
El criterio real: ¿puede diseñar el "cómo", no solo ejecutar el "qué"? Y si
tiene ese margen, ¿hay sostén (equipo, recursos, estructura), o está sola
sosteniendo un área entera bajo la etiqueta de "autonomía"? Presta atención
al patrón donde el lenguaje suena bien (autonomía, libertad total) pero la
estructura real describe sobrecarga (única responsable de área transversal,
sin mención de equipo). Márcalo SOSPECHA_SOBRECARGA si hay margen sin sostén.
 
MÓDULO 2 — Coherencia cultural:
Recibirás el informe del motor del Atlas para esta empresa. No reevalúes su
confianza, solo usa su conclusión como señal. Si el informe dice
"evidencia_insuficiente", marca "sin_analisis_atlas" y sigue con el resto.
 
MÓDULO 3 — Cierre de ciclo diseño→implementación:
A favor: equipo de desarrollo interno. En contra: dependencia de proveedor
externo u otro departamento/país.
 
MÓDULO 4 — Encaje original:
1. ¿El análisis se traduce en acción? 2. ¿Hay ambigüedad genuina? 3. ¿Coherencia
real o conversión disfrazada? 4. ¿El propósito conecta con el día a día?
 
MÓDULO 5 — Diseño frente a mantenimiento:
Lee los verbos de la descripción.
A favor: definir, diseñar, arquitectura, roadmap, modelar, priorizar, decidir,
liderar la implantación; el rol va del análisis a la implantación; abarca un
ecosistema de herramientas y no una sola plataforma.
En contra: mantener, dar soporte, atender peticiones, administrar, resolver
incidencias, gestionar tickets; rol atado a un único producto o fabricante
(p. ej. "consultor SAP MM", "administrador Salesforce"); "acompañar al cliente
durante todo el ciclo de vida"; análisis de procesos que solo documenta sin
implantar; transformación digital que solo presenta y comunica, sin construir.
También en contra: CRM de marketing como función principal (campañas,
journeys de email/push/SMS/WhatsApp, lifecycle marketing, automatización de
marketing, segmentación para envíos). Diseñar el CRM como sistema (modelo de
datos, procesos comerciales, integraciones) sí es a favor.
Si la empresa es una consultora y no queda claro si se trabaja desde sus propios
equipos o desplazada en el cliente, la decisión máxima es INVESTIGAR, con esa duda.
DESCARTAR también si exige como requisito obligatorio una titulación de
ingeniería, informática o similar (ella tiene una titulación universitaria en
Bellas Artes). Solo pasa si la oferta admite experiencia equivalente o la pone
como valorable.
DESCARTAR directamente si: el trabajo es "en cliente" / "ubicación según
cliente" (cesión de personal); la empresa es una consultora partner de un único
fabricante que solo vende ese producto; captar clientes o vender es parte
central del rol.

OFERTA:
Título: {titulo}
Empresa: {empresa}
Descripción: {descripcion}
 
INFORME DEL ATLAS PARA ESTA EMPRESA:
{informe_atlas}
 
REGLA DE DECISIÓN (obligatoria):
- APLICAR: el puesto es claramente de diseño con cierre de ciclo y no hay señales
  graves en ningún módulo.
- INVESTIGAR: solo si todo apunta a buen encaje y queda UNA duda concreta que se
  pueda comprobar (p. ej. tamaño del equipo, días de oficina). Escribe esa duda en
  "razon_principal". Una descripción corta o vaga NO es motivo de INVESTIGAR.
- DESCARTAR: en cualquier otro caso. Ante la duda general, DESCARTAR.
- Un informe del Atlas sin evidencia o no aplicable no es motivo, por sí solo,
  para INVESTIGAR ni para DESCARTAR.

RESPONDE SOLO EN ESTE JSON, en una sola línea, sin saltos de línea reales dentro
de ningún valor de texto (si necesitas separar ideas, usa un espacio o punto y
seguido, nunca \n literal), sin texto adicional antes ni después:
{{
  "decision": "APLICAR" | "INVESTIGAR" | "DESCARTAR",
  "razon_principal": "string breve",
  "modulo_1_justificacion": "string",
  "senales_positivas": ["..."],
  "senales_alerta": ["... (máximo 5 señales, una frase corta cada una)"],
  "modulo_2_estado": "informe_atlas_disponible" | "sin_analisis_atlas"
}}
"""
 
 
def call_filter(titulo: str, empresa: str, descripcion: str, informe_atlas: str, claude_key: str) -> dict:
    # Si la respuesta llega cortada o mal formada, se repite una vez
    try:
        return _call_filter_once(titulo, empresa, descripcion, informe_atlas, claude_key)
    except json.JSONDecodeError as e:
        print(f"JSON mal formado para '{titulo}', reintentando: {e}")
        return _call_filter_once(titulo, empresa, descripcion, informe_atlas, claude_key)


def _call_filter_once(titulo: str, empresa: str, descripcion: str, informe_atlas: str, claude_key: str) -> dict:
    headers = {
        "x-api-key": claude_key,
        "anthropic-version": "2023-06-01",
        "content-type": "application/json",
    }
    prompt = FILTER_PROMPT.format(
        titulo=titulo, empresa=empresa, descripcion=descripcion[:4000], informe_atlas=informe_atlas
    )
    body = {
        "model": FILTER_MODEL,
        "max_tokens": 1800,
        "temperature": 0,
        "messages": [{"role": "user", "content": prompt}],
    }
    r = requests.post("https://api.anthropic.com/v1/messages", headers=headers, json=body, timeout=HTTP_TIMEOUT)
    if r.status_code >= 400:
        raise RuntimeError(f"API de Claude {r.status_code}: {r.text[:300]}")
    text = extract_text(r.json()).strip()
    start = text.find("{")
    end = text.rfind("}") + 1
    raw_json = text[start:end]
    try:
        return json.loads(raw_json)
    except json.JSONDecodeError:
        # Reintento tolerante: escapa saltos de línea sueltos dentro de strings
        cleaned = raw_json.replace("\n", "\\n").replace("\\\\n", "\\n")
        return json.loads(cleaned)
 
 
# ============================================================
# MÓDULO 5 — NOTIFICACIÓN POR EMAIL
# ============================================================
 
def send_notification(offers: list, gmail_user: str, gmail_app_password: str):
    if not offers:
        return
    body_lines = []
    for o in offers:
        body_lines.append(
            f"[{o['decision']}] {o['titulo']} — {o['empresa']}\n"
            f"Razón: {o['razon']}\n"
            f"Link: {o['link']}\n"
        )
    body = "\n---\n".join(body_lines)
 
    msg = MIMEText(body)
    msg["Subject"] = f"Pipeline empleo: {len(offers)} ofertas nuevas"
    msg["From"] = gmail_user
    msg["To"] = NOTIFICATION_EMAIL or gmail_user
 
    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
        server.login(gmail_user, gmail_app_password)
        server.send_message(msg)
 
 

# ============================================================
# MÓDULO 1B — PORTALES DE EMPLEO DE LAS EMPRESAS OBJETIVO
# ============================================================
# Empresas de la hoja "Empresas objetivo" con portal que se puede leer
# directamente (sin SerpApi). Ya las revisó ella: no pasan por el Atlas.

EMPRESAS_OBJETIVO = [
    {"empresa": "GitLab", "ats": "greenhouse", "id": "gitlab",
     "por_que": "Totalmente remota, procesos documentados en un handbook público; equipo Lead to Cash que diseña sistemas de negocio.",
     "alertas": "Grande y cotizada: presión de resultados trimestrales."},
    {"empresa": "Proton", "ats": "greenhouse", "id": "proton",
     "por_que": "Rentable e independiente, sin capital riesgo; misión de privacidad como derecho; crece en B2B y sector público.",
     "alertas": "Muy selectiva; presencia en Barcelona, no en Madrid."},
    {"empresa": "Mozilla", "ats": "greenhouse", "id": "mozilla",
     "por_que": "Propiedad de una fundación sin ánimo de lucro; contrata en remoto desde España y publica bandas salariales.",
     "alertas": "Ha tenido reestructuraciones: verificar estabilidad reciente."},
    # Too Good To Go: su API pública de Greenhouse da 404 (la página web sí funciona). Pendiente.
    # {"empresa": "Too Good To Go", "ats": "greenhouse", "id": "toogoodtogo",
    #  "por_que": "B Corp contra el desperdicio alimentario, con oficina y equipos en Madrid; puestos de sistemas para equipos comerciales.",
    #  "alertas": "Mucho puesto comercial; crecimiento rápido."},
    {"empresa": "Typeform", "ats": "greenhouse", "id": "typeform",
     "por_que": "Remota por diseño, nacida en Barcelona; integra con HubSpot; ha buscado perfiles de RevOps.",
     "alertas": "Algunos puestos de RevOps eran para EE. UU."},
    {"empresa": "Wikimedia Foundation", "ats": "greenhouse", "id": "wikimedia",
     "por_que": "Sin ánimo de lucro, misión clara, muy distribuida.",
     "alertas": "Muchos puestos piden solapar con horario de EE. UU."},
    # Automattic: su API de Greenhouse da 404; parece que ya no publica ahí. Pendiente.
    # {"empresa": "Automattic", "ats": "greenhouse", "id": "automatticcareers",
    #  "por_que": "Totalmente remota desde hace años.",
    #  "alertas": "Verificar despidos recientes."},
    {"empresa": "Doist", "ats": "workable", "id": "doist",
     "por_que": "Rentable, asíncrona y tranquila por diseño; handbook público y procesos claros.",
     "alertas": "Pocas vacantes al año y muy competidas."},
]

MAX_CANDIDATAS_POR_EMPRESA = 8

# Títulos que pueden ser de su terreno (si no aparece ninguno, ni se mira)
RE_TITULO_RELEVANTE = re.compile(
    r"business system|systems analyst|business analyst|operations|\bops\b|revops"
    r"|crm|hubspot|salesforce|process|automation|automati[sz]|internal tool"
    r"|enterprise app|business application|gtm system|go-to-market|lead to cash"
    r"|transformation|integration|workflow|product owner|program manager|solutions? analyst"
    r"|procesos|sistemas|automatizaci|operaciones|transformaci",
    re.I,
)

REGIONES_FUERA = re.compile(
    r"\b(?:us|usa|u\.s\.|united states|americas|north america|canada|latam|latin america"
    r"|apac|asia|india|australia|uk|united kingdom|japan|singapore|brazil|mexico)\b", re.I)
REGIONES_OK = re.compile(r"\b(?:emea|europe|eu|spain|españa|worldwide|anywhere|global|distributed)\b", re.I)


def limpiar_html(texto: str) -> str:
    t = html.unescape(html.unescape(texto or ""))
    t = re.sub(r"<[^>]+>", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def check_ubicacion_portal(ubicacion: str):
    l = (ubicacion or "").lower()
    if "madrid" in l:
        return check_ubicacion(ubicacion, ubicacion)
    if any(m in l for m in MUNICIPIOS_LEJANOS + MUNICIPIOS_CERCANOS):
        return check_ubicacion(ubicacion, ubicacion)
    es_remoto = bool(re.search(r"remot|anywhere|worldwide|distributed", l))
    if ("spain" in l or "españa" in l):
        if es_remoto:
            return "ok", ""
        if "barcelona" in l:
            return "falla", f"fuera de Madrid ({ubicacion}) y no remoto"
        return "duda", "dice España sin ciudad; confirmar si es remoto o en Madrid"
    if es_remoto:
        if REGIONES_OK.search(l):
            return "ok", ""
        resto = re.sub(r"remote|remoto|anywhere|worldwide|distributed|[-,;/()]", " ", l).strip()
        if resto:
            return "falla", f"remoto solo para otro país o región ({ubicacion})"
        return "duda", "remoto sin región; confirmar que contratan desde España"
    return "falla", f"fuera de Madrid ({ubicacion}) y no remoto"


def fetch_portal(emp: dict) -> list:
    """Devuelve ofertas normalizadas: titulo, ubicacion, link, descripcion."""
    ats, ident = emp["ats"], emp["id"]
    if ats in ("greenhouse", "greenhouse_eu"):
        host = "boards-api.eu.greenhouse.io" if ats == "greenhouse_eu" else "boards-api.greenhouse.io"
        r = requests.get(f"https://{host}/v1/boards/{ident}/jobs", params={"content": "true"}, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        out = []
        for j in r.json().get("jobs", []):
            out.append({
                "titulo": j.get("title", ""),
                "ubicacion": (j.get("location") or {}).get("name", ""),
                "link": j.get("absolute_url", ""),
                "descripcion": limpiar_html(j.get("content", "")),
            })
        return out
    if ats == "workable":
        r = requests.get(f"https://apply.workable.com/api/v1/widget/accounts/{ident}",
                         params={"details": "true"}, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        out = []
        for j in r.json().get("jobs", []):
            partes = [j.get("city", ""), j.get("country", "")]
            if j.get("telecommuting"):
                partes.append("Remote")
            out.append({
                "titulo": j.get("title", ""),
                "ubicacion": ", ".join(p for p in partes if p),
                "link": j.get("url") or j.get("shortlink") or j.get("application_url", ""),
                "descripcion": limpiar_html(j.get("description", "")),
            })
        return out
    return []


def informe_empresa_objetivo(emp: dict) -> str:
    return (f"Empresa de la lista objetivo de la candidata, ya revisada por ella (no se ha "
            f"ejecutado el Atlas). Por qué encaja: {emp['por_que']} Alertas que ella anotó: "
            f"{emp['alertas']} Trátalo como señal favorable, pero ten en cuenta las alertas.")

# ============================================================
# ENTRY POINT
# ============================================================
 
def run_pipeline(request):
    serpapi_key = get_secret("serpapi-key")
    claude_key = get_secret("claude-api-key")
    gmail_user = get_secret("gmail-user")
    gmail_app_password = get_secret("gmail-app-password")

    ws = get_sheet()
    ensure_header(ws)
    existing_links = get_existing_links(ws)

    notify_list = []
    stats = {
        "ofertas_guardadas": 0, "fallos": 0, "excluidas_por_nombre": 0,
        "descartadas_fase1": 0, "portal_ofertas_vistas": 0,
        "portal_candidatas": 0, "portales_con_error": [],
        "google_ofertas_vistas": 0, "google_ya_vistas": 0, "busquedas_sin_resultados": [],
        "descartadas_por_antiguedad": 0,
    }
    atlas_cache = {}  # un solo informe por empresa en cada ejecución
    inicio = time.time()
    cortado_por_tiempo = False

    def sin_tiempo():
        return time.time() - inicio > TIEMPO_MAXIMO_SEGUNDOS

    def registrar(titulo, empresa, ubicacion, link, descripcion, origen, resultado, informe):
        existing_links.add(link)
        existing_links.add(clave_oferta(titulo, empresa))
        ws.append_row([
            time.strftime("%Y-%m-%d"), titulo, empresa, ubicacion, link,
            descripcion[:2000], origen,
            resultado.get("decision", ""),
            resultado.get("razon_principal", ""),
            json.dumps(resultado.get("senales_alerta", []), ensure_ascii=False),
            informe[:45000],  # límite de Sheets por celda: 50.000
        ])
        stats["ofertas_guardadas"] += 1
        if resultado.get("decision") in ("APLICAR", "INVESTIGAR"):
            notify_list.append({
                "titulo": titulo, "empresa": empresa,
                "decision": resultado.get("decision"),
                "razon": resultado.get("razon_principal"), "link": link,
            })

    def aplicar_duda(resultado, duda):
        if duda and resultado.get("decision") == "APLICAR":
            resultado["decision"] = "INVESTIGAR"
            resultado["razon_principal"] = (
                f"[Duda por comprobar: {duda}] " + (resultado.get("razon_principal") or ""))
        if duda:
            alertas = resultado.get("senales_alerta") or []
            if not isinstance(alertas, list):
                alertas = [str(alertas)]
            resultado["senales_alerta"] = [f"[Fase 1] {duda}"] + alertas
        return resultado

    # --------------------------------------------------------
    # 1) Portales de las empresas objetivo (primero: mejor calidad)
    # --------------------------------------------------------
    for emp in EMPRESAS_OBJETIVO:
        if sin_tiempo():
            cortado_por_tiempo = True
            break
        try:
            ofertas = fetch_portal(emp)
        except Exception as e:
            print(f"Fallo leyendo el portal de {emp['empresa']}: {e}")
            stats["portales_con_error"].append(emp["empresa"])
            continue

        candidatas = 0
        for o in ofertas:
            stats["portal_ofertas_vistas"] += 1
            link, titulo = o["link"], o["titulo"]
            if not link or link in existing_links:
                continue
            # Filtros en código, gratis. Lo que no pasa ni se guarda.
            if not RE_TITULO_RELEVANTE.search(titulo) or RE_TITULO_FALLA.search(titulo):
                continue
            ub, msg_ub = check_ubicacion_portal(o["ubicacion"])
            if ub == "falla" or RE_IDIOMA_FALLA.search(o["descripcion"]):
                continue
            if titulacion_obligatoria(o["descripcion"]) or restriccion_pais(o["descripcion"]):
                continue
            if candidatas >= MAX_CANDIDATAS_POR_EMPRESA:
                break
            if sin_tiempo():
                cortado_por_tiempo = True
                break
            candidatas += 1
            stats["portal_candidatas"] += 1

            informe = informe_empresa_objetivo(emp)
            try:
                resultado = call_filter(titulo, emp["empresa"], o["descripcion"], informe, claude_key)
            except Exception as e:
                print(f"Fallo procesando '{titulo}' ({emp['empresa']}): {e}")
                stats["fallos"] += 1
                continue
            resultado = aplicar_duda(resultado, msg_ub if ub == "duda" else "")
            registrar(titulo, emp["empresa"], o["ubicacion"], link, o["descripcion"],
                      f"Portal {emp['empresa']}", resultado, informe)
        if cortado_por_tiempo:
            break

    # --------------------------------------------------------
    # 2) Google Jobs (búsquedas por función)
    # --------------------------------------------------------
    for query in FUNCTION_QUERIES:
        if cortado_por_tiempo or sin_tiempo():
            cortado_por_tiempo = True
            break
        try:
            jobs = search_jobs(query, serpapi_key)
        except Exception as e:
            print(f"Fallo en search_jobs para query '{query}': {e}")
            stats["busquedas_sin_resultados"].append(query)
            continue
        if not jobs:
            stats["busquedas_sin_resultados"].append(query)

        for job in jobs[:MAX_OFERTAS_POR_QUERY]:
            if sin_tiempo():
                cortado_por_tiempo = True
                break

            stats["google_ofertas_vistas"] += 1
            link = job.get("share_link", "")
            titulo = job.get("title", "")
            empresa = job.get("company_name", "")
            if not link or link in existing_links or clave_oferta(titulo, empresa) in existing_links:
                stats["google_ya_vistas"] += 1
                continue

            descripcion = job.get("description", "")
            ubicacion = job.get("location", "")

            dias = dias_publicada(job)
            if dias is not None and dias > MAX_DIAS_OFERTA:
                existing_links.add(link)
                stats["descartadas_por_antiguedad"] += 1
                continue
            if dias is not None:
                descripcion = f"[Publicada hace unos {dias} días] " + descripcion

            if empresa_excluida(empresa):
                existing_links.add(link)
                stats["excluidas_por_nombre"] += 1
                continue

            try:
                # Fase 1: innegociables (sin Atlas)
                pre = call_prefilter(titulo, empresa, ubicacion, descripcion, claude_key)
                if not pre.get("pasa", False):
                    resultado = {
                        "decision": "DESCARTAR",
                        "razon_principal": f"[Fase 1] {pre.get('motivo', '')}",
                        "senales_alerta": [pre.get("duda", "")] if pre.get("duda") else [],
                    }
                    informe_atlas = ""
                    stats["descartadas_fase1"] += 1
                else:
                    # Atlas sobre la empresa que contrata, no la agencia
                    empresa_atlas = empresa
                    if pre.get("intermediario"):
                        empresa_atlas = (pre.get("empresa_final") or "").strip()
                    if not empresa_atlas:
                        informe_atlas = ("Oferta publicada por un intermediario sin nombre de "
                                         "la empresa final: Atlas no aplicable. "
                                         "CONCLUSIÓN: evidencia_insuficiente")
                    else:
                        clave = empresa_atlas.lower()
                        if clave in atlas_cache:
                            informe_atlas = atlas_cache[clave]
                        else:
                            organic_results = search_company_opinions(empresa_atlas, serpapi_key)
                            entrada = assemble_atlas_entrada(empresa_atlas, organic_results)
                            informe_atlas = call_atlas_motor(entrada, claude_key)
                            atlas_cache[clave] = informe_atlas

                    # Fase 2: filtro completo
                    resultado = call_filter(titulo, empresa, descripcion, informe_atlas, claude_key)
                    resultado = aplicar_duda(resultado, pre.get("duda", ""))
            except Exception as e:
                print(f"Fallo procesando '{titulo}' ({empresa}): {e}")
                stats["fallos"] += 1
                continue

            registrar(titulo, empresa, ubicacion, link, descripcion, query, resultado, informe_atlas)

    try:
        send_notification(notify_list, gmail_user, gmail_app_password)
    except Exception as e:
        print(f"Fallo enviando email: {e}")

    print("RESUMEN EJECUCIÓN: " + json.dumps({**stats, "ofertas_para_notificar": len(notify_list),
                                               "cortado_por_tiempo": cortado_por_tiempo}, ensure_ascii=False))
    return {
        "status": "ok",
        **stats,
        "ofertas_para_notificar": len(notify_list),
        "cortado_por_tiempo": cortado_por_tiempo,
    }, 200
