import datetime
import enum
import json
import logging
import os
import random
import re
import string
from urllib.parse import quote
import pandas as pd
from websocket import create_connection
import requests

logger = logging.getLogger(__name__)

# Pre-compile regex patterns for better performance
# Pattern to extract message type from raw socket message
_RE_MESSAGE_TYPE = re.compile(r'"m":"(.+?)",')
# Pattern to extract payload from raw socket message
_RE_PAYLOAD = re.compile(r'"p":(.+?"}"])}')
# Pattern to extract series data from raw data
_RE_SERIES_DATA = re.compile(r'"s":\[(.+?)\}\]')
# Pattern to split data fields (escaped brackets for compatibility)
_RE_SPLIT_DATA = re.compile(r"\[|:|,|\]")


class Interval(enum.Enum):
    """
    Enum for TradingView chart intervals.
    """
    in_1_minute = "1"
    in_3_minute = "3"
    in_5_minute = "5"
    in_15_minute = "15"
    in_30_minute = "30"
    in_45_minute = "45"
    in_1_hour = "1H"
    in_2_hour = "2H"
    in_3_hour = "3H"
    in_4_hour = "4H"
    in_daily = "1D"
    in_weekly = "1W"
    in_monthly = "1M"


class OhlcDatafeed:
    """
    Main class for interacting with TradingView data feed.
    Allows authentication and retrieval of historical data.
    """
    __sign_in_url = 'https://www.tradingview.com/accounts/signin/'
    __search_url = 'https://symbol-search.tradingview.com/symbol_search/v3/?text={}&hl=1&exchange={}&lang=en&search_type=undefined&domain=production'
    __user_agent = (
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
        'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
    )
    __ws_headers = {
        "Origin": "https://www.tradingview.com",
        "User-Agent": __user_agent,
    }
    __http_headers = {
        "Origin": "https://www.tradingview.com",
        "Referer": "https://www.tradingview.com/",
        "User-Agent": __user_agent,
    }
    __signin_headers = {
        'Referer': 'https://www.tradingview.com',
        'User-Agent': __user_agent,
    }
    __ws_timeout = 10

    def __init__(
        self,
        username: str = None,
        password: str = None,
        auth_token: str = None,
    ) -> None:
        """Create OhlcDatafeed object

        Args:
            username (str, optional): tradingview username. Defaults to None.
            password (str, optional): tradingview password. Defaults to None.
            auth_token (str, optional): tradingview auth token or sessionid. Defaults to None.
        """

        self.ws_debug = False

        # Authenticate and get token
        if auth_token:
            self.token = auth_token
        elif username is None and password is None and os.environ.get("TV_AUTH_TOKEN"):
            self.token = os.environ.get("TV_AUTH_TOKEN")
        else:
            self.token = self.__auth(username, password)

        if self.token is None:
            self.token = "unauthorized_user_token"
            logger.warning(
                "you are using nologin method, data you access may be limited"
            )

        self.ws = None
        self.session = self.__generate_session()
        self.chart_session = self.__generate_chart_session()

    def __auth(self, username, password):
        """
        Authenticate with TradingView to get the auth token.
        
        Args:
            username (str): TradingView username
            password (str): TradingView password
            
        Returns:
            str: Auth token or None if failed.
        """
        if (username is None or password is None):
            token = None
        else:
            data = {"username": username,
                    "password": password,
                    "remember": "on"}
            try:
                response = requests.post(
                    url=self.__sign_in_url, data=data, headers=self.__signin_headers, timeout=10)
                resp_json = response.json()
                if 'user' in resp_json and 'auth_token' in resp_json['user']:
                    token = resp_json['user']['auth_token']
                else:
                    logger.error(
                        f"signin failed (TradingView may require reCAPTCHA; pass auth_token or set TV_AUTH_TOKEN): {resp_json}"
                    )
                    token = None
            except Exception as e:
                logger.error(f'error while signin: {e}')
                token = None

        return token

    def __create_connection(self):
        """
        Create a websocket connection to TradingView data server.
        """
        logging.debug("creating websocket connection")
        self.session = self.__generate_session()
        self.chart_session = self.__generate_chart_session()
        self.ws = create_connection(
            "wss://data.tradingview.com/socket.io/websocket",
            header=self.__ws_headers,
            timeout=self.__ws_timeout,
        )

    @staticmethod
    def __filter_raw_message(text):
        """
        Filter the raw message from websocket to extract relevant parts.
        
        Args:
            text (str): Raw message string.
            
        Returns:
            tuple: (message_type, payload) or None if not found.
        """
        try:
            # parsing the message
            found = _RE_MESSAGE_TYPE.search(text).group(1)
            found2 = _RE_PAYLOAD.search(text).group(1)

            return found, found2
        except AttributeError:
            logger.error("error in filter_raw_message")

    @staticmethod
    def __generate_session():
        """
        Generate a random session ID for quoting.
        
        Returns:
            str: Session ID starting with 'qs_'
        """
        stringLength = 12
        letters = string.ascii_lowercase
        # Use list comprehension and join for better performance
        random_string = "".join(random.choice(letters)
                                for i in range(stringLength))
        return f"qs_{random_string}"

    @staticmethod
    def __generate_chart_session():
        """
        Generate a random chart session ID.
        
        Returns:
            str: Session ID starting with 'cs_'
        """
        stringLength = 12
        letters = string.ascii_lowercase
        # Use list comprehension and join for better performance
        random_string = "".join(random.choice(letters)
                                for i in range(stringLength))
        return f"cs_{random_string}"

    @staticmethod
    def __prepend_header(st):
        """
        Prepend the header to the message string required by TradingView protocol.
        Format: ~m~<length>~m~<message>
        """
        return f"~m~{len(st)}~m~{st}"

    @staticmethod
    def __construct_message(func, param_list):
        """
        Construct the JSON message with function and parameters.
        """
        return json.dumps({"m": func, "p": param_list}, separators=(",", ":"))

    def __create_message(self, func, paramList):
        """
        Create the full formatted message to send over websocket.
        """
        return self.__prepend_header(self.__construct_message(func, paramList))

    def __send_message(self, func, args):
        """
        Send a message to the websocket connection.
        
        Args:
            func (str): Function name to call on server.
            args (list): List of arguments for the function.
        """
        m = self.__create_message(func, args)
        if self.ws_debug:
            print(m)
        self.ws.send(m)

    @staticmethod
    def __create_df(raw_data, symbol):
        """
        Create a pandas DataFrame from the raw data received.
        
        Args:
            raw_data (str): Raw data string from websocket.
            symbol (str): Symbol name.
            
        Returns:
            pd.DataFrame: OHLCV DataFrame with datetime column.
        """
        try:
            match = _RE_SERIES_DATA.search(raw_data)
            if not match:
                logger.error("No series data found in response")
                return None
                
            out = match.group(1)
            
            # Use raw string split once
            x = out.split(',{"')
            
            # Pre-allocate list for performance
            data = []
            
            # Optimized parsing loop
            volume_data = True
            
            for xi in x:
                # Split using pre-compiled regex
                parts = _RE_SPLIT_DATA.split(xi)
                
                # Timestamp is at index 4
                try:
                    ts = datetime.datetime.fromtimestamp(float(parts[4]))
                except (IndexError, ValueError):
                    continue
                
                row = [ts]
                
                # OHLCV data typically at indices 5-9
                # parts[5]: open, parts[6]: high, parts[7]: low, parts[8]: close, parts[9]: volume
                for i in range(5, 10):
                    # skip converting volume data if does not exists
                    if not volume_data and i == 9:
                        row.append(0.0)
                        continue
                    
                    if i >= len(parts):
                         row.append(0.0)
                         continue
                         
                    val_str = parts[i]
                        
                    try:
                        row.append(float(val_str))
                    except ValueError:
                        # If parsing fails (e.g. at the end for volume), treat as 0
                        volume_data = False
                        row.append(0.0)
                        # Avoid excessive logging in loop for performance
                        # logger.debug('no volume data')

                data.append(row)

            # Create DataFrame
            df = pd.DataFrame(
                data, columns=["datetime", "open",
                               "high", "low", "close", "volume"]
            )
            # Add symbol column at the beginning
            df.insert(0, "symbol", value=symbol)
            return df
        except AttributeError:
            logger.error("no data, please check the exchange and symbol")

    @staticmethod
    def __format_symbol(symbol, exchange, contract: int = None):
        """
        Format the symbol string based on exchange and contract type.
        
        Args:
            symbol (str): Symbol ticker.
            exchange (str): Exchange name.
            contract (int, optional): Contract type (1 for current, 2 for next).
            
        Returns:
            str: Formatted symbol string.
        """
        if ":" in symbol:
            pass
        elif contract is None:
            symbol = f"{exchange}:{symbol}"
        elif isinstance(contract, int):
            symbol = f"{exchange}:{symbol}{contract}!"
        else:
            raise ValueError("not a valid contract")

        return symbol

    def get_hist(
        self,
        symbol: str,
        exchange: str = "NSE",
        interval: Interval = Interval.in_daily,
        n_bars: int = 10,
        fut_contract: int = None,
        extended_session: bool = False,
    ) -> pd.DataFrame:
        """get historical data

        Args:
            symbol (str): symbol name
            exchange (str, optional): exchange, not required if symbol is in format EXCHANGE:SYMBOL. Defaults to None.
            interval (Interval, optional): chart interval. Defaults to Interval.in_daily.
            n_bars (int, optional): no of bars to download, max 5000. Defaults to 10.
            fut_contract (int, optional): None for cash, 1 for continuous current contract in front, 2 for continuous next contract in front . Defaults to None.
            extended_session (bool, optional): regular session if False, extended session if True, Defaults to False.

        Returns:
            pd.Dataframe: dataframe with sohlcv as columns
        """
        symbol = self.__format_symbol(
            symbol=symbol, exchange=exchange, contract=fut_contract
        )

        interval = interval.value

        self.__create_connection()

        raw_data_params = []
        try:
            # Send authentication and session creation messages
            self.__send_message("set_auth_token", [self.token])
            self.__send_message("chart_create_session", [self.chart_session, ""])
            self.__send_message("quote_create_session", [self.session])

            # Request quote fields
            self.__send_message(
                "quote_set_fields",
                [
                    self.session,
                    "ch", "chp", "current_session", "description", "local_description",
                    "language", "exchange", "fractional", "is_tradable", "lp",
                    "lp_time", "minmov", "minmove2", "original_name", "pricescale",
                    "pro_name", "short_name", "type", "update_mode", "volume",
                    "currency_code", "rchp", "rtc",
                ],
            )

            # Add symbols to session
            self.__send_message(
                "quote_add_symbols", [self.session, symbol]
            )
            self.__send_message("quote_fast_symbols", [self.session, symbol])

            # Resolve symbol with appropriate session type (regular vs extended)
            session_type = "extended" if extended_session else "regular"
            symbol_json = f'={{"symbol":"{symbol}","adjustment":"splits","session":"{session_type}"}}'

            self.__send_message(
                "resolve_symbol",
                [
                    self.chart_session,
                    "symbol_1",
                    symbol_json,
                ],
            )

            # Create series request
            self.__send_message(
                "create_series",
                [self.chart_session, "s1", "s1", "symbol_1", interval, n_bars],
            )
            self.__send_message("switch_timezone", [
                                self.chart_session, "exchange"])

            # Receive data loop
            logger.debug(f"getting data for {symbol}...")

            while True:
                try:
                    result = self.ws.recv()
                    if not result:
                        break
                    # Echo TradingView heartbeat frames to keep connection alive
                    if "~h~" in result and re.fullmatch(r"(?:~m~\d+~m~~h~\d+)+", result):
                        self.ws.send(result)
                        continue
                    raw_data_params.append(result)
                except Exception as e:
                    logger.error(e)
                    break

                if "series_completed" in result or "symbol_error" in result or "series_error" in result:
                    break
        finally:
            if self.ws is not None:
                try:
                    self.ws.close()
                except Exception:
                    pass
                self.ws = None

        # Join all received parts for processing
        # Use join instead of string concatenation in loop for performance
        raw_data = "\n".join(raw_data_params)

        return self.__create_df(raw_data, symbol)

    def search_symbol(self, text: str, exchange: str = ''):
        """
        Search for a symbol on TradingView.
        
        Args:
            text (str): Search query text.
            exchange (str, optional): Exchange to filter by. Defaults to ''.
            
        Returns:
            list: List of matching symbol dictionaries.
        """
        url = self.__search_url.format(quote(text), quote(exchange))

        symbols_list = []
        try:
            resp = requests.get(url, headers=self.__http_headers, timeout=10)
            resp.raise_for_status()

            # Clean response text and parse JSON
            cleaned_text = resp.text.replace('</em>', '').replace('<em>', '')
            parsed = json.loads(cleaned_text)
            if isinstance(parsed, dict):
                symbols_list = parsed.get("symbols", [])
            elif isinstance(parsed, list):
                symbols_list = parsed
        except Exception as e:
            logger.error(e)

        return symbols_list


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    tv = OhlcDatafeed()
    print(tv.get_hist("CRUDEOIL", "MCX", fut_contract=1))
    print(tv.get_hist("NIFTY", "NSE", fut_contract=1))
    print(
        tv.get_hist(
            "EICHERMOT",
            "NSE",
            interval=Interval.in_1_hour,
            n_bars=500,
            extended_session=False,
        )
    )
