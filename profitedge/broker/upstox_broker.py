import logging
import upstox_client
from upstox_client.rest import ApiException
from profitedge.broker.base_broker import Broker
from profitedge.feeds.upstox_mapper import get_mapper

logger = logging.getLogger(__name__)

class UpstoxBroker(Broker):
    """Live broker implementation using Upstox V2 API."""

    def __init__(self, access_token: str):
        super().__init__()
        if not access_token:
            logger.critical("UpstoxBroker: UPSTOX_ACCESS_TOKEN is missing!")
            raise ValueError("Missing UPSTOX_ACCESS_TOKEN. Please update .env")

        self.configuration = upstox_client.Configuration()
        self.configuration.access_token = access_token
        self.api_client = upstox_client.ApiClient(self.configuration)

        self.order_api = upstox_client.OrderApi(self.api_client)
        self.portfolio_api = upstox_client.PortfolioApi(self.api_client)
        self.user_api = upstox_client.UserApi(self.api_client)
        
        self.mapper = get_mapper()

        # Validate token on startup
        self._validate_token()

    def _validate_token(self):
        """Validates the Upstox access token by hitting the profile API."""
        try:
            profile = self.user_api.get_profile(api_version="2.0")
            if profile.status == "success":
                user_id = profile.data.user_id
                logger.info(f"UpstoxBroker: Auth successful. Logged in as User ID: {user_id}")
            else:
                raise ValueError(f"Upstox auth response unexpected: {profile}")
        except ApiException as e:
            logger.critical(f"UpstoxBroker: Authentication failed. Your token may be expired or invalid. Error: {e.reason}")
            logger.critical("ACTION REQUIRED: Please generate a new daily UPSTOX_ACCESS_TOKEN and update your .env file.")
            raise SystemExit(1)
        except Exception as e:
            logger.critical(f"UpstoxBroker: Connection failed. {e}")
            raise SystemExit(1)

    async def place_order(
        self,
        symbol: str,
        side: str,
        qty: int,
        order_type: str,
        price: float = None,
    ) -> str:
        
        instrument_key = self.mapper.get_instrument_key(symbol)
        if not instrument_key:
            logger.error(f"Cannot place order. Missing Upstox instrument key for symbol: {symbol}")
            return ""

        upstox_side = "BUY" if side.upper() == "BUY" else "SELL"
        upstox_type = "LIMIT" if order_type.upper() == "LIMIT" else "MARKET"

        req = upstox_client.PlaceOrderRequest(
            quantity=qty,
            product="D",  # Intraday
            validity="DAY",
            price=price if upstox_type == "LIMIT" else 0.0,
            instrument_token=instrument_key,
            order_type=upstox_type,
            transaction_type=upstox_side,
            disclosed_quantity=0,
            trigger_price=0.0,
            is_amo=False
        )

        try:
            api_resp = self.order_api.place_order(req, api_version="2.0")
            if api_resp.status == "success":
                order_id = api_resp.data.order_id
                logger.info(f"UpstoxBroker: Order placed successfully. ID: {order_id}")
                return order_id
            else:
                logger.error(f"UpstoxBroker: Order placement failed - {api_resp}")
                return ""
        except ApiException as e:
            logger.error(f"UpstoxBroker: Order API Error - {e}")
            return ""

    async def cancel_order(self, order_id: str) -> bool:
        if not order_id:
            return False
            
        try:
            api_resp = self.order_api.cancel_order(order_id=order_id, api_version="2.0")
            if api_resp.status == "success":
                logger.info(f"UpstoxBroker: Order {order_id} cancelled.")
                return True
            return False
        except ApiException as e:
            logger.error(f"UpstoxBroker: Cancel order failed - {e}")
            return False

    async def get_order_status(self, order_id: str) -> dict:
        self.record_last_status_poll()
        if not order_id:
            return {}

        try:
            # We must use order history to get the status. Upstox order_details requires order_id
            api_resp = self.order_api.get_order_details(order_id=order_id, api_version="2.0")
            if api_resp.status == "success":
                # api_resp.data returns list of order modifications. The last one is the latest status.
                latest_order = api_resp.data[-1] 
                
                # Normalize status to internal terminology
                upstox_status = latest_order.status.upper()
                internal_status = "PENDING"
                if upstox_status in ["COMPLETE"]:
                    internal_status = "FILLED"
                elif upstox_status in ["CANCELLED", "REJECTED"]:
                    internal_status = upstox_status
                elif upstox_status == "PARTIALLY FILLED":
                    internal_status = "PARTIAL"

                return {
                    "order_id": order_id,
                    "status": internal_status,
                    "filled_qty": int(latest_order.filled_quantity),
                    "filled_price": float(latest_order.average_price),
                    "timestamp": latest_order.order_timestamp
                }
        except ApiException as e:
            logger.error(f"UpstoxBroker: Could not fetch order status for {order_id} - {e}")
            
        return {}

    async def get_positions(self) -> list[dict]:
        try:
            api_resp = self.portfolio_api.get_positions(api_version="2.0")
            pos_list = []
            if api_resp.status == "success" and api_resp.data:
                for pos in api_resp.data:
                    # Get standard symbol from the Upstox trading symbol
                    symbol_nse = pos.trading_symbol
                    
                    internal_pos = {
                        "symbol": symbol_nse,
                        "qty": int(pos.net_quantity), # Can be positive (long) or negative (short)
                        "entry_price": float(pos.average_price),
                        "side": "BUY" if pos.net_quantity > 0 else "SELL",
                        "unrealised_pnl": float(pos.pnl)
                    }
                    if int(pos.net_quantity) != 0:
                        pos_list.append(internal_pos)
            return pos_list
        except ApiException as e:
            logger.error(f"UpstoxBroker: Positions API fail - {e}")
            return []

    async def get_account_equity(self) -> float:
        try:
            api_resp = self.user_api.get_user_fund_margin(segment="SEC", api_version="2.0")
            if api_resp.status == "success":
                # Using total available margin + active positions value conceptually
                # Depending on API, available_margin is cash + collateral
                return float(api_resp.data.equity.available_margin)
            return 0.0
        except ApiException as e:
            logger.error(f"UpstoxBroker: Equity API fail - {e}")
            return 0.0
