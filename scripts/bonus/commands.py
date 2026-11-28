"""CLI commands for the three-VM cluster experiments."""

from pathlib import Path

import click

from scripts.bonus import backup as backups
from scripts.bonus import demo, topology, worker


@click.group(invoke_without_command=True)
@click.pass_context
def bonus(ctx: click.Context) -> None:
    """Cluster health, placement and worker experiments."""
    if ctx.invoked_subcommand is None:
        click.echo(ctx.get_help())


@bonus.command()
def check() -> int:
    """Live health and evidence."""
    return demo.run_bonus(demo.check, workers=True)


@bonus.command()
def cross_shard() -> int:
    """Concurrent cross-shard transfers."""
    return demo.run_bonus(demo.cross_shard, workers=True)


@bonus.command()
@click.argument("directory", type=click.Path(path_type=Path, file_okay=False))
def backup(directory: Path) -> int:
    """Stream a quiet three-database checkpoint to independent storage."""
    return demo.run_bonus(backups.create, workers=True, directory=directory)


@bonus.command()
@click.argument(
    "directory", type=click.Path(path_type=Path, exists=True, file_okay=False)
)
def restore_check(directory: Path) -> int:
    """Restore into disposable Docker PostgreSQL; no Kubernetes writes."""
    return backups.restore_check(directory) or 0


@bonus.command(name="worker")
@click.option(
    "--backup-dir",
    required=True,
    type=click.Path(path_type=Path, exists=True, file_okay=False),
)
@click.option(
    "--outage-seconds",
    default=90,
    show_default=True,
    type=click.IntRange(30, 600),
    help="Minimum survivor observation window after first sample.",
)
def worker_command(backup_dir: Path, outage_seconds: int) -> int:
    """Guided worker interruption (isolated lab only)."""
    return demo.run_bonus(
        demo.worker, workers=True, backup_dir=backup_dir, outage_seconds=outage_seconds
    )


@bonus.command()
@click.option("--apply", is_flag=True, help="Perform the planned switchover")
def align(apply: bool) -> int:
    """Plan or apply switchover."""
    return demo.run_bonus(topology.align, workers=True, apply=apply)


@bonus.command(name="topology")
@click.option("--allow-relocated", is_flag=True)
def topology_command(allow_relocated: bool) -> int:
    """Verify cluster placement."""
    return demo.run_bonus(topology.check_topology, allow_relocated=allow_relocated)


@bonus.command()
@click.argument("node")
def lost_worker(node: str) -> int:
    """Read-only lost worker report."""
    return demo.run_bonus(worker.lost_worker_report, node=node)


@bonus.command()
@click.argument("directory", type=click.Path(path_type=Path, file_okay=False))
def physical_checkpoint(directory: Path) -> int:
    """Create physical backups and a common quiescent WAL recovery point."""
    from scripts.bonus import disaster

    return demo.run_bonus(
        disaster.physical_checkpoint, workers=True, directory=directory
    )


@bonus.command()
@click.argument(
    "directory", type=click.Path(path_type=Path, exists=True, file_okay=False)
)
def physical_restore(directory: Path) -> int:
    """Restore three new isolated CNPG clusters and verify the checkpoint."""
    from scripts.bonus import disaster

    return demo.run_bonus(disaster.restore_rehearsal, workers=True, directory=directory)


@bonus.command()
@click.argument("directory", type=click.Path(path_type=Path, file_okay=False))
def control_checkpoint(directory: Path) -> int:
    """Record the financial state before control-plane destruction."""
    from scripts.bonus import disaster

    return demo.run_bonus(
        disaster.control_plane_checkpoint, workers=True, directory=directory
    )


@bonus.command()
@click.argument(
    "directory", type=click.Path(path_type=Path, exists=True, file_okay=False)
)
def control_verify(directory: Path) -> int:
    """Verify restored cluster identity, database state and fresh scheduling."""
    from scripts.bonus import disaster

    return demo.run_bonus(
        disaster.control_plane_verify, workers=True, directory=directory
    )


@bonus.command()
@click.argument(
    "directory", type=click.Path(path_type=Path, exists=True, file_okay=False)
)
@click.argument("node")
def permanent_worker(directory: Path, node: str) -> int:
    """Destroy a lab worker under load, rebuild redundancy and audit transactions."""
    from scripts.bonus import permanent

    return demo.run_bonus(permanent.run, workers=True, directory=directory, node=node)
