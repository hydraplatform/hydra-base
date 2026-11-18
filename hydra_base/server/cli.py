"""
``hydra-api-server`` console entry point:

    hydra-api-server run [--host H] [--port P] [--workers N]
    hydra-api-server manifest [--write | --check]
    hydra-api-server permissions        read-only report of who would be denied what
"""
import argparse
import sys


def main(argv=None):
    parser = argparse.ArgumentParser(prog='hydra-api-server')
    sub = parser.add_subparsers(dest='command', required=True)

    run = sub.add_parser('run', help='serve the API')
    run.add_argument('--host')
    run.add_argument('--port', type=int)
    run.add_argument('--workers', type=int, default=1)

    man = sub.add_parser('manifest', help='print, write or check the API manifest')
    man.add_argument('--write', action='store_true')
    man.add_argument('--check', action='store_true')

    sub.add_parser('permissions', help='report roles that lack permissions the API requires (read-only)')

    args = parser.parse_args(argv)

    if args.command == 'manifest':
        from ..api import manifest
        flags = [f for f in ('--write', '--check') if getattr(args, f[2:])]
        return manifest.main(flags)

    if args.command == 'permissions':
        from .permissions_report import main as report
        return report()

    import uvicorn
    from .config import load_settings
    settings = load_settings()
    uvicorn.run('hydra_base.server.app:create_app', factory=True,
                host=args.host or settings.host, port=args.port or settings.port,
                workers=args.workers)
    return 0


if __name__ == '__main__':
    sys.exit(main())
