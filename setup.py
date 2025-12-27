from setuptools import setup

with open("README.md", "r") as fh:
    long_description = fh.read()

setup(
    name="ohlcdatafeed",
    version="2.1.0",
    packages=["ohlcDatafeed"],
    url="",
    project_urls={
    },
    license="MIT License",
    author="Joseph Jose",
    author_email="",
    description="TradingView historical data downloader",
    long_description_content_type="text/markdown",
    long_description=long_description,
    install_requires=[
        "setuptools",
        "pandas",
        "websocket-client",
        "requests"
    ],
)
