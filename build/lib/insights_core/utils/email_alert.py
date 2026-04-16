import os
import logging
from typing import List, Optional, Union
import requests
from msal import ConfidentialClientApplication
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart


class EmailAlert:
    """
    Multi-backend email alert sender.

    Backends:
      - "graph": Microsoft Graph using client_credentials (sends as a user)
      - "smtp": classic SMTP (supports TLS)
    """

    def __init__(
        self,
        backend: str = "graph",
        # Graph settings
        graph_tenant_id: Optional[str] = None,
        graph_client_id: Optional[str] = None,
        graph_client_secret: Optional[str] = None,
        sender_user_id: Optional[str] = None,
        graph_scope: Optional[List[str]] = None,
        # SMTP settings
        smtp_from: Optional[str] = None,
        smtp_password: Optional[str] = None,
        smtp_server: str = "smtp.gmail.com",
        smtp_port: int = 587,
        smtp_starttls: bool = True,
        request_timeout: int = 30,
        logger: Optional[logging.Logger] = None,
    ):
        backend = backend.lower()
        if backend not in ("graph", "smtp"):
            raise ValueError("backend must be 'graph' or 'smtp'")
        self._backend = backend
        self._logger = logger or logging.getLogger(__name__)

        # Graph (client credentials)
        self._graph_tenant_id = graph_tenant_id
        self._graph_client_id = graph_client_id
        self._graph_client_secret = graph_client_secret
        self._sender_user_id = sender_user_id
        self._graph_scope = graph_scope or ["https://graph.microsoft.com/.default"]
        self._graph_base = "https://graph.microsoft.com/v1.0"
        self._request_timeout = request_timeout

        # SMTP
        self._smtp_from = smtp_from
        self._smtp_password = smtp_password
        self._smtp_server = smtp_server
        self._smtp_port = smtp_port
        self._smtp_starttls = smtp_starttls

        # MSAL app lazy-init
        self._msal_app: Optional[ConfidentialClientApplication] = None
        self._msal_token_cache = None

        self._ensure_creds()

    def _ensure_creds(self):
        if self._backend == "graph":
            missing = [
                name
                for name, val in (
                    ("graph_tenant_id", self._graph_tenant_id),
                    ("graph_client_id", self._graph_client_id),
                    ("graph_client_secret", self._graph_client_secret),
                    ("sender_user_id", self._sender_user_id),
                )
                if not val
            ]
            if missing:
                raise ValueError(f"Missing Graph configuration: {', '.join(missing)}")

    def _init_msal(self):
        if self._msal_app is None:
            authority = f"https://login.microsoftonline.com/{self._graph_tenant_id}"
            self._msal_app = ConfidentialClientApplication(
                client_id=self._graph_client_id,
                authority=authority,
                client_credential=self._graph_client_secret,
            )

    def _acquire_graph_token(self) -> str:
        self._init_msal()
        result = self._msal_app.acquire_token_silent(
            scopes=self._graph_scope, account=None
        )
        if not result:
            result = self._msal_app.acquire_token_for_client(scopes=self._graph_scope)
        if not result or "access_token" not in result:
            err = result.get("error") if isinstance(result, dict) else str(result)
            desc = result.get("error_description") if isinstance(result, dict) else ""
            raise RuntimeError(f"Graph token acquisition failed: {err} {desc}")
        return result["access_token"]

    def _graph_send(
        self,
        subject: str,
        html_body: str,
        to: Optional[Union[str, List[str]]] = None,
        cc: Optional[Union[str, List[str]]] = None,
        bcc: Optional[Union[str, List[str]]] = None,
        save_to_sent: bool = True,
    ) -> bool:
        to_list = self._ensure_list(to)
        cc_list = self._ensure_list(cc)
        bcc_list = self._ensure_list(bcc)

        message = {
            "subject": subject,
            "body": {"contentType": "HTML", "content": html_body},
            "toRecipients": [{"emailAddress": {"address": a}} for a in to_list],
        }
        if cc_list:
            message["ccRecipients"] = [
                {"emailAddress": {"address": a}} for a in cc_list
            ]
        if bcc_list:
            message["bccRecipients"] = [
                {"emailAddress": {"address": a}} for a in bcc_list
            ]

        payload = {"message": message, "saveToSentItems": bool(save_to_sent)}

        token = self._acquire_graph_token()
        url = f"{self._graph_base}/users/{self._sender_user_id}/sendMail"
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

        resp = requests.post(
            url, json=payload, headers=headers, timeout=self._request_timeout
        )
        if resp.status_code == 202:
            self._logger.info("Graph: email queued (202 Accepted)")
            return True
        else:
            self._logger.error(
                "Graph sendMail failed: %s %s", resp.status_code, resp.text
            )
            raise RuntimeError(f"Graph sendMail failed: {resp.status_code} {resp.text}")

    def _ensure_list(self, x: Optional[Union[str, List[str]]]) -> List[str]:
        if x is None:
            return []
        if isinstance(x, str):
            return [x]
        return list(x)

    def _smtp_send(
        self,
        subject: str,
        html_body: str,
        to: Optional[Union[str, List[str]]] = None,
        cc: Optional[Union[str, List[str]]] = None,
        bcc: Optional[Union[str, List[str]]] = None,
    ) -> bool:
        to_list = self._ensure_list(to)
        cc_list = self._ensure_list(cc)
        bcc_list = self._ensure_list(bcc)
        all_recipients = to_list + cc_list + bcc_list
        if not all_recipients:
            raise ValueError("No recipients provided for SMTP send")

        if not self._smtp_from or not self._smtp_password:
            raise ValueError(
                "SMTP credentials (smtp_from/smtp_password) are required for SMTP backend"
            )

        message = MIMEMultipart()
        message["From"] = self._smtp_from
        message["To"] = ", ".join(to_list) if to_list else ""
        if cc_list:
            message["Cc"] = ", ".join(cc_list)
        message["Subject"] = subject
        # Attach HTML; caller can pass plain text or HTML in html_body
        message.attach(MIMEText(html_body, "html"))

        server = None
        try:
            server = smtplib.SMTP(
                self._smtp_server, self._smtp_port, timeout=self._request_timeout
            )
            server.ehlo()
            if self._smtp_starttls:
                server.starttls()
                server.ehlo()
            server.login(self._smtp_from, self._smtp_password)
            server.sendmail(self._smtp_from, all_recipients, message.as_string())
            self._logger.info(
                "SMTP: message sent to %d recipients", len(all_recipients)
            )
            return True
        except Exception as exc:
            self._logger.exception("SMTP send failed: %s", exc)
            raise
        finally:
            if server:
                try:
                    server.quit()
                except Exception:
                    pass

    def send(
        self,
        subject: str,
        html_body: str,
        to: Optional[Union[str, List[str]]] = None,
        cc: Optional[Union[str, List[str]]] = None,
        bcc: Optional[Union[str, List[str]]] = None,
        save_to_sent: bool = True,
    ) -> bool:
        """
        Send email. Returns True on success or raises on failure.
        """
        if self._backend == "graph":
            return self._graph_send(
                subject, html_body, to=to, cc=cc, bcc=bcc, save_to_sent=save_to_sent
            )
        else:
            return self._smtp_send(subject, html_body, to=to, cc=cc, bcc=bcc)


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()

    ea = EmailAlert(
        backend="graph",
        graph_tenant_id=os.getenv("EMAIL_APP_TENANT_ID"),
        graph_client_id=os.getenv("EMAIL_APP_CLIENT_ID"),
        graph_client_secret=os.getenv("EMAIL_APP_CLIENT_SECRET"),
        sender_user_id=os.getenv("EMAIL_APP_SENDER_USER_ID"),
    )

    try:
        res = ea.send(
            subject="[POC] Daily check",
            html_body="<p>Daily check OK ✅</p>",
            to="anuj.chauhan@particle41.com",
        )
        print("send result:", res)
    except Exception as e:
        print("send failed:", e)
