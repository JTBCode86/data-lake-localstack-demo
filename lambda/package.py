from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile


with ZipFile("/output/lake-file-processor.zip", "w", ZIP_DEFLATED) as archive:
    archive.write("/source/handler.py", "handler.py")
    root = Path("/opt/deps")
    for path in root.rglob("*"):
        if path.is_file() and "__pycache__" not in path.parts:
            archive.write(path, path.relative_to(root))
