"""
A class for downloading from membermojo
"""

import getpass
import logging
import re
from http.cookiejar import CookieJar
from typing import Any, cast
import requests

from .url import URL
from .mojo_member import Member
from .mojo_transaction import Transaction

logger = logging.getLogger(__name__)

PAYMENT_TABLES = ("completed_payments", "payment_items")

# membermojo returns this page, rather than an error, when not logged in
LOGIN_MARKER = "<mm2-loginpage"


def is_login_page(html: str) -> bool:
    """
    Check whether membermojo returned the login page

    :param html: The HTML of a page which needs a login

    :return: True when it is the login page, so the session is not logged in
    """
    return LOGIN_MARKER in html


def _table_count(payments_db: Transaction, table_name: str) -> int:
    """
    Count the rows in one table of the payments database

    :param payments_db: Transaction object for the payments database
    :param table_name: Name of the table to count

    :return: Number of rows, or 0 if the table does not exist yet
    """
    payments_db.set_table(table_name)
    return payments_db.count()


class Download:
    """A class for managing Membermojo downloads"""

    def __init__(
        self, shortname: str, cookie_jar: CookieJar, debug: bool = False
    ) -> None:
        """
        Initialise the class

        :param shortname: the membermojo shortname
        :param cookie_jar: a CookieJar with the session cookie, or empty to get one
        :param debug: (optional) If True, print sensitive responses such as the
            CSRF token and failed login pages. Defaults to False.
        """
        self.url = URL(shortname)
        self.cookie_jar = cookie_jar
        self.debug = debug
        self.session = requests.Session()
        # requests' Session.cookies is typed as RequestsCookieJar, but any
        # http.cookiejar.CookieJar is accepted at runtime; cast keeps the
        # original jar object so callers can save it afterwards.
        self.session.cookies = cast(Any, cookie_jar)

    def fill_login(self) -> dict[str, str]:
        """
        Prompt for email and password to get login data

        :return: a dict of the login data
        """
        email = input("📧 Enter your Membermojo email: ").strip()
        password = getpass.getpass("🔐 Enter your password: ").strip()

        # Submit login form (this triggers verification email if needed)
        return {"email": email, "password": password}

    def mojo_login(
        self, login_data: dict[str, str], email_verify: bool = False
    ) -> None:
        """
        Login to membermojo, cookie jar should be saved afterwards with updated cookie

        :param login_data: a dict containing email and password for requests
        :param email_verify: if True membermojo email verification will be triggered
            if login fails, or no cookie found to create a new session cookie

        :raises ValueError: If authentication fails and email_verify is False
        """
        if not self.session.cookies:
            if not email_verify:
                raise ValueError("⚠️ No cookies found — email verification required.")
            # trigger_email already submits the login and the verification link,
            # so posting the password again would send a second login attempt.
            logger.info("🍪 No cookies saved, triggering email verification.")
            self.trigger_email(login_data)
        else:
            self.session.post(self.url.login, data=login_data)

        # Attempt to access a protected page to verify login worked
        logger.info("Verifying login with: %s", self.url.test)
        verify_response = self.session.get(self.url.test)
        if is_login_page(verify_response.text):
            if email_verify:
                logger.warning(
                    "📧 Authentication failed, triggering email verification"
                )
                self.trigger_email(login_data)
            else:
                raise ValueError(
                    "⚠️ Authentication Failed — email verification required."
                )

    def trigger_email(self, login_data: dict[str, str]) -> None:
        """
        Triggers a login verification email, prompts the user for the verification URL,
        and then submits it to complete the login process.

        :param login_data: A dictionary containing login credentials (e.g., email)

        :raises: ValueError: If a CSRF token cannot be found or if the login form submission fails
        """
        self.session.cookies.clear()
        response = self.session.post(self.url.login, data=login_data)

        if "check your email" in response.text.lower() or response.ok:
            logger.info(
                "✅ Login submitted — check your inbox for a verification link."
            )

            # Get CSRF token from homepage
            homepage = self.session.get(self.url.base_url)
            match = re.search(r'"csrf_token":"([^"]+)"', homepage.text)
            if not match:
                raise ValueError("❌ Could not find CSRF token.")

            csrf_token = match.group(1)
            if self.debug:
                logger.debug("✅ CSRF token: %s", csrf_token)

            # Ask user for the verification link
            verification_url = input(
                "🔗 Paste the verification URL from the email: "
            ).strip()

            # Submit the verification request
            verify_response = self.session.post(
                verification_url, data={"csrf_token": csrf_token}
            )

            # Output
            if verify_response.ok:
                logger.info("✅ Verification successful. You're now logged in.")
            else:
                logger.warning(
                    "⚠️ Verification failed (HTTP %s).", verify_response.status_code
                )

        else:
            if self.debug:
                logger.debug("%s", response.text)
            raise ValueError("❌ Failed to submit login form.")

    def download_pending_payments(self) -> list[Any]:
        """
        Download the pending payments.

        They are imported into an in-memory database, so no table is kept between
        runs.

        :return: A list of pending payment rows, empty when there are none
        """
        pending_db = Transaction(":memory:", "", table_name="pending_payments")
        pending_db.download_csv(self.session, self.url.pending_payments)
        return list(pending_db) if pending_db.table_exists() else []

    def download_membermojo(
        self,
        member_db_path: str,
        payments_db_path: str,
        db_key: str,
    ) -> tuple[Member, Transaction]:
        """
        Download and link Membermojo data (current members and payments).

        :param member_db_path: Path to the member SQLite database (can be :memory:)
        :param payments_db_path: Path to the payments SQLite database (can be :memory:)
        :param db_key: Key for encrypted databases
        :return: A tuple of (Member instance, Transaction instance)
        """

        # Download Current Member Data
        member_db = Member(member_db_path, db_key)
        member_start = member_db.count()
        member_db.download_csv(self.session, self.url.members())
        member_added = member_db.count() - member_start
        logger.info(
            "Member Database: Total: %s, Added: %s", member_db.count(), member_added
        )

        # Download Payment Data
        payments_db = Transaction(payments_db_path, db_key)
        payment_start = {
            name: _table_count(payments_db, name) for name in PAYMENT_TABLES
        }

        # Download both tables into the same DB
        payments_db.download_csv(
            self.session, self.url.completed_payments, table_name="completed_payments"
        )
        payments_db.download_csv(
            self.session, self.url.payment_items, table_name="payment_items"
        )

        # Count each table on its own, so the view's extra rows are not mixed in
        for name in PAYMENT_TABLES:
            total = _table_count(payments_db, name)
            logger.info(
                "%s: Total: %s, Added: %s",
                name,
                total,
                total - payment_start[name],
            )

        # Link Payment Items to Completed Payments
        payments_db.link_items()
        logger.info("Linked completed_payments and payment_items via SQL Table.")

        return member_db, payments_db
