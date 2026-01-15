"""
Setup script for job_engine.
"""

from setuptools import setup, find_packages

setup(
    name="job_engine",
    version="0.1.0",
    description="Python-only local job processing engine",
    author="Job Engine Team",
    packages=find_packages(),
    install_requires=[
        "click>=8.0.0",
    ],
    entry_points={
        "console_scripts": [
            "engine=engine.cli:cli",
        ],
    },
    python_requires=">=3.9",
)
