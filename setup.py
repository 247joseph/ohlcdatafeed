from setuptools import setup

with open("README.md", "r") as fh:
    long_description = fh.read()

setup(
    name="ohlcdatafeed",
    version="2.1.1",
    packages=["ohlcDatafeed"],
    url="https://github.com/247joseph/ohlcdatafeed",
    project_urls={
        "Source": "https://github.com/247joseph/ohlcdatafeed",
        "Bug Tracker": "https://github.com/247joseph/ohlcdatafeed/issues",
    },
    license="MIT",
    author="Joseph Jose",
    author_email="",
    description="Working TradingView historical and live OHLCV data downloader (drop-in tvDatafeed replacement)",
    long_description_content_type="text/markdown",
    long_description=long_description,
    python_requires=">=3.8",
    keywords=["tradingview", "tvdatafeed", "ohlcv", "stock-data", "algo-trading", "nse", "market-data"],
    install_requires=[
        "setuptools",
        "pandas",
        "websocket-client",
        "requests"
    ],
)
