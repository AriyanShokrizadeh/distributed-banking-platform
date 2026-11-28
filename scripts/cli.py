"""Unified command line for the banking experiments."""

import subprocess
from types import SimpleNamespace

import click
import httpx

from scripts import suite
from scripts.bonus.commands import bonus


@click.group(
    invoke_without_command=True,
    context_settings={"help_option_names": ["-h", "--help"]},
)
@click.pass_context
def app(ctx: click.Context) -> None:
    """Run banking experiments and infrastructure audits."""
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())
        for group in suite.EXPERIMENTS:
            suite.show_experiments(group)


def run_assignment(
    group: str, numbers: tuple[int, ...], list_only: bool, **options
) -> int:
    if list_only:
        suite.show_experiments(group)
        return 0
    numbers = numbers or tuple(suite.DEFAULT_NUMBERS)
    limit = len(suite.EXPERIMENTS[group])
    if len(set(numbers)) != len(numbers) or any(not 1 <= n <= limit for n in numbers):
        raise click.UsageError(f"Choose unique experiment numbers from 1 to {limit}")
    if 2 not in numbers and any(
        options.get(key) is not None for key in ("account", "requests")
    ):
        raise click.UsageError("--account and --requests require experiment 2")
    if 6 not in numbers and options.get("point") is not None:
        raise click.UsageError("--point requires experiment 6")
    return suite.run_suite(SimpleNamespace(group=group, numbers=numbers, **options))


@app.command()
@click.argument("numbers", nargs=-1, type=int)
@click.option(
    "--list", "list_only", is_flag=True, help="List experiments without running"
)
@click.option("--pause", is_flag=True, help="Pause before each experiment")
@click.option("--keep-going", is_flag=True, help="Continue after a failure")
@click.option("--account", help="Account for experiment 2")
@click.option(
    "--requests", type=click.IntRange(min=2), help="Requests for experiment 2"
)
@click.option(
    "--point",
    type=click.Choice(["prepared", "commit"]),
    help="Crash point for experiment 6",
)
def a2(numbers, list_only, **options) -> int:
    """Run Docker Compose experiments (default: 1–7)."""
    return run_assignment("a2", numbers, list_only, **options)


@app.command()
@click.argument("numbers", nargs=-1, type=int)
@click.option(
    "--list", "list_only", is_flag=True, help="List experiments without running"
)
@click.option("--pause", is_flag=True, help="Pause before each experiment")
@click.option("--keep-going", is_flag=True, help="Continue after a failure")
def a3(numbers, list_only, **options) -> int:
    """Run Kubernetes experiments (default: 1–7)."""
    return run_assignment("a3", numbers, list_only, **options)


@app.command()
def check() -> int:
    """Live Kubernetes and database audit."""
    from scripts.assignment3.checks import main

    return main()


@app.command()
def preflight() -> int:
    """Check local project files and configuration."""
    from scripts.preflight import main

    return main()


app.add_command(bonus)


def main(argv: list[str] | None = None) -> int:
    try:
        return (
            app.main(args=argv, prog_name="python -m scripts", standalone_mode=False)
            or 0
        )
    except click.ClickException as exc:
        exc.show()
        raise SystemExit(exc.exit_code) from None
    except (click.Abort, KeyboardInterrupt, EOFError):
        click.echo("\nCancelled.")
        return 130
    except (
        RuntimeError,
        AssertionError,
        ValueError,
        OSError,
        ImportError,
        subprocess.SubprocessError,
        httpx.HTTPError,
    ) as exc:
        click.echo(f"FAILED: {exc}")
        return 1
