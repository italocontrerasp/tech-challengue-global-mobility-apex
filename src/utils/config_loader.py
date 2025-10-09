import os
import yaml


def load_config(config_path: str) -> dict:
    """
    Carga un archivo YAML de configuración desde la raíz del proyecto.
    """
    # ✅ Obtener raíz del proyecto (una carpeta arriba de src/)
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
    abs_path = os.path.join(project_root, config_path)

    if not os.path.exists(abs_path):
        raise FileNotFoundError(f"❌ No se encontró el archivo de configuración en: {abs_path}")

    with open(abs_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)

    if not isinstance(config, dict):
        raise TypeError(f"⚠️ El archivo YAML no tiene formato válido: {abs_path}")

    # ✅ Normalizar rutas relativas dentro de app
    if "app" in config:
        for key in ["input_path", "output_base_path"]:
            if key in config["app"] and not os.path.isabs(config["app"][key]):
                config["app"][key] = os.path.join(project_root, config["app"][key])

    print(f"✅ Configuración cargada desde: {abs_path}")
    print(f"📁 Ruta normalizada del input: {config['app']['input_path']}")
    return config
