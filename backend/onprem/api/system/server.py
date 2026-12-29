"""Compatible ASGI/CLI entry point. Composition and routes live in api.app."""
import os
from backend.onprem.api.app import create_app

app = create_app()


def log_config():
    """uvicorn's default logging with timestamps, and the backend's own loggers (INFO and up) on the same handler.

    Without the 'backend' entry, module loggers have no handler and only WARNING+ reaches stderr, untimestamped."""
    import copy
    from uvicorn.config import LOGGING_CONFIG
    config = copy.deepcopy(LOGGING_CONFIG)
    config['formatters']['default']['fmt'] = '%(asctime)s %(levelprefix)s %(message)s'
    config['formatters']['access']['fmt'] = '%(asctime)s %(levelprefix)s %(client_addr)s - "%(request_line)s" %(status_code)s'
    config['loggers']['backend'] = dict(handlers=['default'], level='INFO', propagate=False)
    return config


def main():
    import uvicorn
    uvicorn.run(app, proxy_headers=False, host=os.environ.get('CITYVERSE_HOST', '127.0.0.1'),
                port=int(os.environ.get('CITYVERSE_PORT', '8000')), log_level='info', log_config=log_config())


if __name__ == '__main__':
    main()
