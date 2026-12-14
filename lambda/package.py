from zipfile import ZIP_DEFLATED, ZipFile


def create_package(source, destination):
    with ZipFile(destination, "w", ZIP_DEFLATED) as archive:
        archive.write(source, "handler.py")


if __name__ == "__main__":
    create_package("/source/handler.py", "/output/lake-file-processor.zip")
