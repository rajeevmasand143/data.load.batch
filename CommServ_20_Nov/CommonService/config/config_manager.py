from dynaconf import Dynaconf

config = Dynaconf(
    settings_files=["settings.toml"],
    environments=True,          # enables [default], [production], etc.
    # load_dotenv=True,           # reads .env automatically
    envvar_prefix="COMMONSERVICE",  # allows env override like COMMONSERVICE__S3_BUCKET
)
