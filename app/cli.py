"""Точка входа образа: python -m app.cli producer|consumer|verify"""
import sys

COMMANDS = ('producer', 'consumer', 'verify')


def main() -> None:
    command = sys.argv[1] if len(sys.argv) > 1 else ''
    if command == 'producer':
        from .producer import run
    elif command == 'consumer':
        from .consumer import run
    elif command == 'verify':
        from .verify import run
    else:
        sys.exit(f'usage: python -m app.cli {"|".join(COMMANDS)}')
    run()


if __name__ == '__main__':
    main()
