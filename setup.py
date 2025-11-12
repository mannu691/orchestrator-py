from setuptools import setup, find_packages

setup(
    name="orchestrator",
    version="0.1.0",
    author="MannuG",
    author_email="dev@mannug.xyz",
    description="A distributed workload processing system for bruteforcing",
    url="https://github.com/mannu691/orchestrator-py",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 3 - Alpha",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.8",
    install_requires=[
        "websockets>=12.0",
    ]
)