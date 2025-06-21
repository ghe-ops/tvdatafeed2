import datetime
import enum
import json
import os
import random
import re
import string

import pandas as pd
import requests
from websocket import create_connection

from .console_config import logger


def check_tv_token(token: str) -> bool:
    ws_headers = json.dumps({"Origin": "https://data.tradingview.com"})
    ws_timeout = 5

    def generate_session():
        letters = string.ascii_lowercase
        return "cs_" + "".join(random.choice(letters) for _ in range(12))

    def prepend_header(st):
        return "~m~" + str(len(st)) + "~m~" + st

    def construct_message(func, param_list):
        return json.dumps({"m": func, "p": param_list}, separators=(",", ":"))

    def create_message(func, param_list):
        return prepend_header(construct_message(func, param_list))

    for attempt in range(2):  # Two attempts
        try:
            ws = create_connection("wss://data.tradingview.com/socket.io/websocket", headers=ws_headers, timeout=ws_timeout)

            chart_session = generate_session()

            # Send essential messages
            ws.send(create_message("set_auth_token", [token]))
            ws.send(create_message("chart_create_session", [chart_session, ""]))
            ws.send(
                create_message("resolve_symbol", [chart_session, "symbol_1", '={"symbol":"NSE:NIFTY","adjustment":"splits","session":"regular"}'])
            )
            ws.send(create_message("create_series", [chart_session, "s1", "s1", "symbol_1", "12H", 10]))

            raw_data = ""
            while True:
                result = ws.recv()
                raw_data += result + "\n"
                if "series_completed" in result:
                    break

            ws.close()

            # Check if data contains valid series data
            if re.search(r'"s":\[(.+?)\}\]', raw_data):
                return True

        except Exception:
            if ws:
                ws.close()
            if attempt == 0:
                continue  # Retry on first failure
            return False

    return False


class Interval(enum.Enum):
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
    in_12_hour = "12H"
    in_daily = "1D"
    in_weekly = "1W"
    in_monthly = "1M"


class TvDatafeed:
    __sign_in_url = "https://www.tradingview.com/accounts/signin/"
    __search_url = "https://symbol-search.tradingview.com/symbol_search/v3/?text={}&hl=1&exchange={}&lang=en&search_type=&domain=production"
    __ws_headers = json.dumps({"Origin": "https://data.tradingview.com"})
    __signin_headers = {"Referer": "https://www.tradingview.com"}
    __search_headers = {
        "Referer": "https://www.tradingview.com",
        "Origin": "https://data.tradingview.com",
    }
    __ws_timeout = 5

    def __init__(
        self,
        username: str = None,
        password: str = None,
    ) -> None:
        """Create TvDatafeed object
        Args:
            username (str, optional): tradingview username. Defaults to None.
            password (str, optional): tradingview password. Defaults to None.
        """
        self.ws_debug = False
        self.token = self.__auth(username, password)
        if self.token is None:
            self.token = "unauthorized_user_token"
            logger.warning("[tvDatafeed] you are using nologin method, data you access may be limited")
        self.ws = None
        self.session = self.__generate_session()
        self.chart_session = self.__generate_chart_session()

    def __load_token_from_file(self):
        """Load token from tv/token.txt file if it exists."""
        token_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "token.txt")
        try:
            if os.path.exists(token_path):
                with open(token_path, "r") as file:
                    token = file.read().strip()
                    if token:
                        logger.info("[tvDatafeed] Token loaded from file")
                        return token
        except Exception:
            logger.error(f"[tvDatafeed] Error loading token from file", exc_info=True)
        return None

    def __save_token_to_file(self, token):
        """Save token to tv/token.txt file."""
        token_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "token.txt")
        try:
            with open(token_path, "w") as file:
                file.write(token)
            logger.info("[tvDatafeed] Token saved to file")
        except Exception:
            logger.error(f"[tvDatafeed] Error saving token to file", exc_info=True)

    def __auth(self, username, password):
        """Authenticate user and return token.

        First checks if a valid token exists in token.txt file.
        If not, attempts to authenticate with provided credentials and saves the token.
        """
        # Try to load token from file first
        token = self.__load_token_from_file()

        # If token exists, validate it
        if token is not None:
            try:
                is_valid = check_tv_token(token)
                if is_valid:
                    logger.info("[tvDatafeed] Using saved token - validation successful")
                    return token
                else:
                    logger.info("[tvDatafeed] Saved token is invalid, will authenticate using credentials")
            except Exception:
                logger.error(f"[tvDatafeed] Error validating token", exc_info=True)

        # If no valid token, authenticate with username/password
        if username is None or password is None:
            logger.warning("[tvDatafeed] No credentials provided and no valid token found")
            return None
        else:
            data = {"username": username, "password": password, "remember": "on"}
            try:
                response = requests.post(url=self.__sign_in_url, data=data, headers=self.__signin_headers)
                if response.json().get("code") == "recaptcha_required":
                    logger.warning("[tvDatafeed] Captcha required, skipping login")
                    return None
                token = response.json()["user"]["auth_token"]
                logger.info("[tvDatafeed] Successfully authenticated with credentials")

                # Save the new token
                self.__save_token_to_file(token)

                return token
            except Exception:
                logger.error(f"[tvDatafeed] Error while signing in", exc_info=True)
                return None

    def __create_connection(self):
        logger.debug("[tvDatafeed] creating websocket connection")
        self.ws = create_connection(
            "wss://data.tradingview.com/socket.io/websocket",
            headers=self.__ws_headers,
            timeout=self.__ws_timeout,
        )

    @staticmethod
    def __filter_raw_message(text):
        try:
            found = re.search('"m":"(.+?)",', text).group(1)
            found2 = re.search('"p":(.+?"}"])}', text).group(1)

            return found, found2
        except AttributeError:
            logger.error("[tvDatafeed] error in filter_raw_message")

    @staticmethod
    def __generate_session():
        stringLength = 12
        letters = string.ascii_lowercase
        random_string = "".join(random.choice(letters) for i in range(stringLength))
        return "qs_" + random_string

    @staticmethod
    def __generate_chart_session():
        stringLength = 12
        letters = string.ascii_lowercase
        random_string = "".join(random.choice(letters) for i in range(stringLength))
        return "cs_" + random_string

    @staticmethod
    def __prepend_header(st):
        return "~m~" + str(len(st)) + "~m~" + st

    @staticmethod
    def __construct_message(func, param_list):
        return json.dumps({"m": func, "p": param_list}, separators=(",", ":"))

    def __create_message(self, func, paramList):
        return self.__prepend_header(self.__construct_message(func, paramList))

    def __send_message(self, func, args):
        m = self.__create_message(func, args)
        if self.ws_debug:
            print(m)
        self.ws.send(m)

    @staticmethod
    def __create_df(raw_data, symbol):
        try:
            # Fix 1: Use raw string (r prefix) to avoid escape sequence issues
            out = re.search(r'"s":\[(.+?)\}\]', raw_data).group(1)
            x = out.split(',{"')
            data = list()
            volume_data = True
            for xi in x:
                # Fix 2: Use raw string for the regex pattern
                xi = re.split(r"\[|:|,|\]", xi)
                ts = datetime.datetime.fromtimestamp(float(xi[4]))
                row = [ts]

                for i in range(5, 10):

                    # skip converting volume data if does not exists
                    if not volume_data and i == 9:
                        row.append(0.0)
                        continue
                    try:
                        row.append(float(xi[i]))

                    except ValueError:
                        volume_data = False
                        row.append(0.0)
                        logger.debug("[tvDatafeed] no volume data")

                data.append(row)

            data = pd.DataFrame(data, columns=["datetime", "open", "high", "low", "close", "volume"]).set_index("datetime")
            data.insert(0, "symbol", value=symbol)
            return data
        except AttributeError:
            logger.warning("[tvDatafeed] no data, please check the exchange and symbol")

    @staticmethod
    def __format_symbol(symbol, exchange, contract: int = None):

        if ":" in symbol:
            pass
        elif contract is None:
            symbol = f"{exchange}:{symbol}"

        elif isinstance(contract, int):
            symbol = f"{exchange}:{symbol}{contract}!"

        else:
            raise ValueError("[tvDatafeed] not a valid contract")

        return symbol

    def get_hist(
        self,
        symbol: str,
        exchange: str = "",
        interval: Interval = Interval.in_daily,
        n_bars: int = 10,
        fut_contract: int = None,
        extended_session: bool = False,
    ) -> pd.DataFrame:
        """get historical data

        Args:
            symbol (str): symbol name
            exchange (str, optional): exchange, not required if symbol is in format EXCHANGE:SYMBOL. Defaults to None.
            interval (str, optional): chart interval. Defaults to 'D'.
            n_bars (int, optional): no of bars to download, max 5000. Defaults to 10.
            fut_contract (int, optional): None for cash, 1 for continuous current contract in front, 2 for continuous next contract in front . Defaults to None.
            extended_session (bool, optional): regular session if False, extended session if True, Defaults to False.

        Returns:
            pd.Dataframe: dataframe with sohlcv as columns
        """
        symbol = self.__format_symbol(symbol=symbol, exchange=exchange, contract=fut_contract)

        interval = interval.value

        self.__create_connection()

        self.__send_message("set_auth_token", [self.token])
        self.__send_message("chart_create_session", [self.chart_session, ""])
        self.__send_message("quote_create_session", [self.session])
        self.__send_message(
            "quote_set_fields",
            [
                self.session,
                "ch",
                "chp",
                "current_session",
                "description",
                "local_description",
                "language",
                "exchange",
                "fractional",
                "is_tradable",
                "lp",
                "lp_time",
                "minmov",
                "minmove2",
                "original_name",
                "pricescale",
                "pro_name",
                "short_name",
                "type",
                "update_mode",
                "volume",
                "currency_code",
                "rchp",
                "rtc",
            ],
        )

        self.__send_message("quote_add_symbols", [self.session, symbol, {"flags": ["force_permission"]}])
        self.__send_message("quote_fast_symbols", [self.session, symbol])

        self.__send_message(
            "resolve_symbol",
            [
                self.chart_session,
                "symbol_1",
                '={"symbol":"' + symbol + '","adjustment":"splits","session":' + ('"regular"' if not extended_session else '"extended"') + "}",
            ],
        )
        self.__send_message(
            "create_series",
            [self.chart_session, "s1", "s1", "symbol_1", interval, n_bars],
        )
        self.__send_message("switch_timezone", [self.chart_session, "exchange"])

        raw_data = ""

        logger.debug(f"[tvDatafeed] getting data for {symbol}...")
        while True:
            try:
                result = self.ws.recv()
                raw_data = raw_data + result + "\n"
            except Exception:
                logger.debug("[tvDatafeed]", exc_info=True)
                break

            if "series_completed" in result:
                break

        return self.__create_df(raw_data, symbol)

    def search_symbol(self, text: str, exchange: str = ""):
        url = self.__search_url.format(text, exchange)

        symbols_list = []
        try:
            # Need Referer _and_ Origin headers, otherwise their Nginx frontend returns 403 :-(
            resp = requests.get(url, headers=self.__search_headers, timeout=60)
            resp.raise_for_status()

            # As of v3, this returns a dict: {'symbols_remaining':<int>, 'symbols': [...]}
            symbols_list = json.loads(resp.text).get("symbols", [])
        except Exception:  # pylint: disable=broad-exception-caught
            logger.error("[tvDatafeed]", exc_info=True)

        return symbols_list


if __name__ == "__main__":
    # logger.basicConfig(level=logger.DEBUG)
    tv = TvDatafeed()
    print(
        tv.get_hist(
            "INDEX:BTCUSD",
            interval=Interval.in_daily,
            n_bars=500,
        )
    )
