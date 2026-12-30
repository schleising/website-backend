import logging
from datetime import UTC, datetime, timedelta
from enum import Enum
from threading import Event
from zoneinfo import ZoneInfo

import requests

from system_push import send_system_push
from task_scheduler import TaskScheduler
from utils.periodic import periodic_updates_enabled

from . import (
    CLOUDFLARE_DNS_UPDATE_URL,
    CLOUDFLARE_HEADERS,
    DNS_INFO_COLLECTION,
    SYNOLOGY_API_BASE_URL,
    SYNOLOGY_AUTH_API,
    SYNOLOGY_AUTH_LOGIN_METHOD,
    SYNOLOGY_AUTH_LOGOUT_METHOD,
    SYNOLOGY_AUTH_URL,
    SYNOLOGY_AUTH_VERSION,
    SYNOLOGY_GET_EXTERNAL_IP_API,
    SYNOLOGY_GET_EXTERNAL_IP_METHOD,
    SYNOLOGY_GET_EXTERNAL_IP_URL,
    SYNOLOGY_GET_EXTERNAL_IP_VERSION,
    dyn_dns_details,
)


class RecordType(Enum):
    A = "A"
    CNAME = "CNAME"
    HTTPS = "HTTPS"


class DynDns:
    def __init__(self, scheduler: TaskScheduler) -> None:
        # Store the scheduler
        self.scheduler = scheduler

        # Log whether an error has occurred
        self.error = False

        # Check the external IP every 5 minutes and update DNS when it has changed
        self.scheduler.schedule_task(
            datetime.now(UTC), self.update_dns, timedelta(minutes=5)
        )

    def get_external_ip(self) -> str:
        # Check whether the dyn dns details are set
        if dyn_dns_details is None:
            logging.error("Dyn DNS details are not set.")
            return ""

        # Log into the Synology API
        try:
            response = requests.get(
                url=f"{SYNOLOGY_API_BASE_URL}{SYNOLOGY_AUTH_URL}",
                params={
                    "api": SYNOLOGY_AUTH_API,
                    "version": SYNOLOGY_AUTH_VERSION,
                    "method": SYNOLOGY_AUTH_LOGIN_METHOD,
                    "account": dyn_dns_details.synology_username,
                    "passwd": dyn_dns_details.synology_password,
                },
            )
        except requests.exceptions.RequestException as e:
            logging.error(f"Failed to log into the Synology API (1). Exception: {e}")
            self.error = True
            return dyn_dns_details.current_external_ip

        # If the request was unsuccessful, log the error and return the current external IP
        if response.status_code != requests.codes.ok:
            logging.error(
                f"Failed to log into the Synology API (2). Status code: {response.status_code}"
            )
            self.error = True
            return dyn_dns_details.current_external_ip

        # Convert the response to json
        response_json = response.json()

        # Check whether the response was successful
        if response_json["success"] is False:
            logging.error(
                f"Failed to log into the Synology API (3). Error: {response_json['error']}"
            )
            self.error = True
            return dyn_dns_details.current_external_ip

        # Put the session id in the cookies
        cookies = {"id": response_json["data"]["sid"]}

        # Get the external IP address
        try:
            response = requests.get(
                url=f"{SYNOLOGY_API_BASE_URL}{SYNOLOGY_GET_EXTERNAL_IP_URL}",
                params={
                    "api": SYNOLOGY_GET_EXTERNAL_IP_API,
                    "version": SYNOLOGY_GET_EXTERNAL_IP_VERSION,
                    "method": SYNOLOGY_GET_EXTERNAL_IP_METHOD,
                },
                cookies=cookies,
            )
        except requests.exceptions.RequestException as e:
            logging.error(f"Failed to get the external IP address (4). Exception: {e}")
            self.error = True
            return dyn_dns_details.current_external_ip

        # If the request was unsuccessful, log the error and return the current external IP
        if response.status_code != requests.codes.ok:
            logging.error(
                f"Failed to get the external IP address (5). Status code: {response.status_code}"
            )
            self.error = True
            return dyn_dns_details.current_external_ip

        # Convert the response to json
        response_json = response.json()

        # Check whether the response was successful
        if response_json["success"] is False:
            logging.error(
                f"Failed to get the external IP address (6). Error: {response_json['error']}"
            )
            self.error = True
            return dyn_dns_details.current_external_ip

        # Get the external IP address
        external_ip_address = response_json["data"][0]["ip"]
        logging.debug(f"External IP address currently {external_ip_address}")

        # Log out of the Synology API
        try:
            response = requests.get(
                url=f"{SYNOLOGY_API_BASE_URL}{SYNOLOGY_AUTH_URL}",
                params={
                    "api": SYNOLOGY_AUTH_API,
                    "version": SYNOLOGY_AUTH_VERSION,
                    "method": SYNOLOGY_AUTH_LOGOUT_METHOD,
                },
                cookies=cookies,
            )
        except requests.exceptions.RequestException as e:
            logging.error(f"Failed to log out of the Synology API (7). Exception: {e}")

        # Convert the response to json
        response_json = response.json()

        # Check whether the response was successful
        if response_json["success"] is False:
            logging.error(
                f"Failed to log out of the Synology API (8). Error: {response_json['error']}"
            )

        # If an error occurred previously, log that it has been resolved and reset the error flag
        if self.error:
            logging.info("Error cleared, successfully got the external IP address.")
            self.error = False

        return external_ip_address

    def update_cloudflare_dns(
        self, new_external_ip: str, record_type: RecordType, domain: str | None = None
    ) -> bool:
        # Get the time in the Europe/London timezone
        london_tz = ZoneInfo("Europe/London")
        london_time = datetime.now(london_tz)

        # Create the payload to update the DNS record
        match record_type:
            # A Record type
            case RecordType.A:
                payload = {
                    "name": "schleising.net",
                    "ttl": 1,
                    "type": record_type.value,
                    "comment": f"Updated to {new_external_ip} on {london_time.strftime('%Y-%m-%d %H:%M:%S')}",
                    "content": new_external_ip,
                    "proxied": False,
                }
            # HTTPS Record type
            case RecordType.HTTPS:
                payload = {
                    "name": "schleising.net",
                    "ttl": 1,
                    "type": record_type.value,
                    "comment": f"Updated ipv4hint to {new_external_ip} on {london_time.strftime('%Y-%m-%d %H:%M:%S')}",
                    "data": {
                        "value": f'alpn="h3,h2" ipv4hint="{new_external_ip}"',
                    },
                    "proxied": False,
                }
            # CNAME Record type
            case RecordType.CNAME:
                if domain is None:
                    logging.error("Domain must be provided for CNAME record type.")
                    return False
                payload = {
                    "name": "schleising.net",
                    "ttl": 1,
                    "type": record_type.value,
                    "comment": f"Updated to {new_external_ip} on {london_time.strftime('%Y-%m-%d %H:%M:%S')}",
                    "content": domain,
                    "proxied": False,
                }

        # Log the new external IP
        logging.info(f"Updating DNS record to {new_external_ip}.")

        if CLOUDFLARE_DNS_UPDATE_URL is None or CLOUDFLARE_HEADERS is None:
            logging.error("Cloudflare DNS update configuration is unavailable.")
            return False

        # Send the request to update the DNS record
        try:
            response = requests.request(
                "PATCH",
                CLOUDFLARE_DNS_UPDATE_URL,
                json=payload,
                headers=CLOUDFLARE_HEADERS,
            )
        except requests.exceptions.RequestException as e:
            logging.error(f"Failed to update the DNS record. Exception: {e}")
            return False

        if response.status_code == 200:
            logging.info(f"DNS record updated successfully to {new_external_ip}.")
            return True
        logging.error(
            f"Failed to update the DNS record. Status code: {response.status_code}"
        )
        return False

    def update_dns(self) -> None:
        # Check whether the dyn dns details are set
        if dyn_dns_details is None:
            logging.error("Dyn DNS details are not set.")
            return

        # Get the new external IP
        new_external_ip = self.get_external_ip()

        # If the current external IP is different to the one stored in the dyn dns details, update the dns
        if new_external_ip != dyn_dns_details.current_external_ip:
            # Log that the external IP has changed
            logging.info(
                f"External IP address has changed from {dyn_dns_details.current_external_ip} to {new_external_ip}."
            )

            # Try to update the cloudflare DNS A record
            if self.update_cloudflare_dns(new_external_ip, RecordType.A):
                try:
                    send_system_push(
                        "dyn_dns_success",
                        "DNS Update Succeeded",
                        (
                            "IP Address Changed from "
                            f"{dyn_dns_details.current_external_ip} to {new_external_ip}."
                        ),
                    )
                except Exception:
                    logging.exception("Failed to send dyn DNS success notification")

                # If the DNS record was updated successfully, update the current external IP
                dyn_dns_details.current_external_ip = new_external_ip

                # Update the database with the new external IP
                if DNS_INFO_COLLECTION is not None:
                    DNS_INFO_COLLECTION.update_one(
                        {}, {"$set": {"current_external_ip": new_external_ip}}
                    )

                # If the A record was updated successfully, try to update the HTTPS record
                if self.update_cloudflare_dns(new_external_ip, RecordType.HTTPS):
                    logging.info("HTTPS record updated successfully.")
                else:
                    logging.error("Failed to update the HTTPS record.")
            else:
                try:
                    send_system_push(
                        "dyn_dns_failure",
                        "DNS Update Failed",
                        (
                            f"Tried to update to {new_external_ip} but it failed. "
                            "Current IP Address is "
                            f"{dyn_dns_details.current_external_ip}."
                        ),
                    )
                except Exception:
                    logging.exception("Failed to send dyn DNS failure notification")


def dyn_dns_loop(terminate_event: Event, log_level: int) -> None:
    # Initialise logging
    logging.basicConfig(
        format="Dyn DNS: %(asctime)s - %(levelname)s - %(message)s", level=log_level
    )

    if not periodic_updates_enabled():
        logging.info("Periodic updates disabled; dyn DNS loop exiting")
        return

    # Create a task scheduler
    scheduler = TaskScheduler()

    # Create a DynDns object
    DynDns(scheduler)

    # Run the task scheduler
    scheduler.run(terminate_event)
