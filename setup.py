"""Synchronize SQL resources during Python package builds."""

from pathlib import Path
from shutil import copytree, rmtree

from setuptools import setup
from setuptools.command.build_py import build_py


class BuildWithSQL(build_py):
    """Include current SQL resources in the Python wheel."""

    def run(self):
        root = Path(__file__).resolve().parent
        source = root / "sql"
        target = root / "src" / "sql"

        for directory in ("ddl", "migrations"):
            if not (source / directory).is_dir():
                raise FileNotFoundError(source / directory)

        if target.exists():
            rmtree(target)

        for directory in ("ddl", "migrations"):
            copytree(
                source / directory,
                target / directory,
                ignore=lambda _, names: [
                    name for name in names
                    if name == ".gitkeep"
                ],
            )

        super().run()


setup(cmdclass={"build_py": BuildWithSQL})