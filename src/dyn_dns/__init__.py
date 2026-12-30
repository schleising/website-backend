import logging

from pydantic import BaseModel, ValidationError

from database.database import BackendDatabase


# Model to store the dyn dns details
class DynDnsDetails(BaseModel):
    synology_username: str
    synology_password: str
    current_external_ip: str
    cloudflare_api_base_url: str
    cloudflare_zone_id: str
    cloudflare_dns_record_id: str
    cloudflare_api_token: str


SYNOLOGY_API_BASE_URL = "http://192.168.1.1:8000/webapi"
SYNOLOGY_AUTH_API = "SYNO.API.Auth"
SYNOLOGY_AUTH_URL = "/auth.cgi"
SYNOLOGY_AUTH_VERSION = 3
SYNOLOGY_AUTH_LOGIN_METHOD = "login"
SYNOLOGY_AUTH_LOGOUT_METHOD = "logout"

SYNOLOGY_GET_EXTERNAL_IP_API = "SYNO.Core.DDNS.ExtIP"
SYNOLOGY_GET_EXTERNAL_IP_URL = "/entry.cgi"
SYNOLOGY_GET_EXTERNAL_IP_VERSION = 1
SYNOLOGY_GET_EXTERNAL_IP_METHOD = "list"


# Get a backend database instance
database = BackendDatabase()

# Set the database in use
database.set_database("web_database")

# Set the collection in use
DNS_INFO_COLLECTION = database.get_collection("dns_info")

if DNS_INFO_COLLECTION is not None:
    try:
        # Get the dyn dns details from the database
        dns_info = DNS_INFO_COLLECTION.find_one({})

        # If the dns_info is not None, create a DynDnsDetails instance
        if dns_info is not None:
            # Create a DynDnsDetails instance
            dyn_dns_details = DynDnsDetails.model_validate(dns_info)
        else:
            # If the dns_info is None, log an error and exit
            logging.error("Failed to get the dyn dns details from the database.")
            dyn_dns_details = None
    except ValidationError as e:
        # If the validation fails, log the error and exit
        logging.error(
            f"Failed to get the dyn dns details from the database. Error: {e}"
        )
        dyn_dns_details = None
else:
    # If the collection is None, log an error and exit
    logging.error("Failed to get the collection from the database.")
    dyn_dns_details = None

_cloudflare_dns_update_url: str | None = None
_cloudflare_headers: dict[str, str] | None = None

if dyn_dns_details is not None:
    # Set the cloudflare URL to update the DNS record
    _cloudflare_dns_update_url = (
        f"{dyn_dns_details.cloudflare_api_base_url}/zones/"
        f"{dyn_dns_details.cloudflare_zone_id}/dns_records/{dyn_dns_details.cloudflare_dns_record_id}"
    )

    # Set the headers to include the api key
    _cloudflare_headers = {
        "Content-Type": "application/json",
        "Authorization": f"bearer {dyn_dns_details.cloudflare_api_token}",
    }

CLOUDFLARE_DNS_UPDATE_URL = _cloudflare_dns_update_url
CLOUDFLARE_HEADERS = _cloudflare_headers

from .dyn_dns import dyn_dns_loop

# Export the dyn_dns_loop function
__all__ = [
    "dyn_dns_loop",
]
