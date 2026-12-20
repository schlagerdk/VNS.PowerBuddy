from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import secrets
from typing import Any

import bcrypt
from websockets.asyncio.client import connect

logger = logging.getLogger(__name__)

_STANDARD_BASE64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
_BCRYPT_BASE64 = "./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
_HANDSHAKE_SECONDS = 15.0
_COMMAND_SECONDS = 8.0
_RETRY_SECONDS = 10.0
# A wrong password is not tried again before long: the charger may lock out repeated attempts
_AUTH_RETRY_SECONDS = 600.0


class WattpilotError(Exception):
	"""A short code the dashboard can translate."""


def hash_password(password: str, serial: str, method: str) -> bytes:
	"""Derive the key shared with the charger; Flex models use bcrypt, older ones PBKDF2."""
	if method == "pbkdf2":
		raw = hashlib.pbkdf2_hmac("sha512", password.encode(), serial.encode(), 100000, 256)
		return base64.b64encode(raw)[:32]
	if method != "bcrypt":
		raise WattpilotError("unsupported_charger")

	digits = bytes(ord(char) - ord("0") for char in serial) if serial.isdigit() else serial.encode()
	salt = base64.b64encode(digits[-16:].rjust(16, b"\0")).decode().rstrip("=")
	prefix = "$2a$08$" + salt.translate(str.maketrans(_STANDARD_BASE64, _BCRYPT_BASE64))
	hashed = bcrypt.hashpw(hashlib.sha256(password.encode()).hexdigest().encode(), prefix.encode())
	return hashed[len(prefix):]


def auth_response(token1: str, token2: str, token3: str, key: bytes) -> str:
	inner = hashlib.sha256(token1.encode() + key).hexdigest()
	return hashlib.sha256((token3 + token2 + inner).encode()).hexdigest()


class WattpilotLink:
	"""Keeps one local connection to a Fronius Wattpilot, with its live status and a way to change it."""

	def __init__(self) -> None:
		self.status: dict[str, Any] = {}
		self.connected = False
		self.error: str | None = None
		self._host = ""
		self._password = ""
		self._socket: Any = None
		self._key = b""
		self._secured = True
		self._request_id = 0
		self._pending: dict[str, asyncio.Future[None]] = {}
		self._changed = asyncio.Event()

	def configure(self, host: str, password: str) -> None:
		self._host, self._password = host.strip(), password
		self._changed.set()

	async def run(self) -> None:
		while True:
			self._changed.clear()
			delay = _RETRY_SECONDS
			if not self._host or not self._password:
				self.error = None
				await self._changed.wait()
				continue

			session = asyncio.create_task(self._session())
			changed = asyncio.create_task(self._changed.wait())
			try:
				await asyncio.wait({session, changed}, return_when=asyncio.FIRST_COMPLETED)
				if session.done():
					session.result()
			except WattpilotError as exc:
				self._note_error(str(exc))
				if str(exc) in ("wrong_password", "unsupported_charger"):
					delay = _AUTH_RETRY_SECONDS
			except Exception as exc:
				logger.debug("Wattpilot connection ended: %r", exc)
				self._note_error("unreachable")
			finally:
				session.cancel()
				changed.cancel()
				await asyncio.gather(session, changed, return_exceptions=True)
				self._reset()

			if not self._changed.is_set():
				try:
					await asyncio.wait_for(self._changed.wait(), delay)
				except TimeoutError:
					pass

	def _note_error(self, code: str) -> None:
		if self.error != code:
			logger.warning("Wattpilot: %s", code)
		self.error = code

	def _reset(self) -> None:
		self.connected = False
		self.status = {}
		self._socket = None
		for future in self._pending.values():
			if not future.done():
				future.set_exception(WattpilotError("unreachable"))
		self._pending.clear()

	async def _session(self) -> None:
		async with connect(f"ws://{self._host}/ws", max_size=8 * 1024 * 1024, open_timeout=_HANDSHAKE_SECONDS) as socket:
			async with asyncio.timeout(_HANDSHAKE_SECONDS):
				await self._log_in(socket)
			self._socket = socket
			async for raw in socket:
				self._handle(json.loads(raw))
		raise WattpilotError("unreachable")

	async def _log_in(self, socket: Any) -> None:
		serial, model = "", ""
		async for raw in socket:
			message = json.loads(raw)
			kind = message.get("type")
			if kind == "hello":
				serial = str(message.get("serial") or "")
				model = str(message.get("devicetype") or "")
				self._secured = bool(message.get("secured"))
			elif kind == "authRequired":
				method = message.get("hash") or ("bcrypt" if model == "wattpilot_flex" else "pbkdf2")
				self._key = await asyncio.to_thread(hash_password, self._password, serial, method)
				token3 = secrets.token_hex(16)
				answer = auth_response(message["token1"], message["token2"], token3, self._key)
				await socket.send(json.dumps({"type": "auth", "token3": token3, "hash": answer}))
			elif kind == "authError":
				raise WattpilotError("wrong_password")
			elif kind == "authSuccess":
				return
		raise WattpilotError("unreachable")

	def _handle(self, message: dict[str, Any]) -> None:
		kind = message.get("type")
		if kind in ("fullStatus", "deltaStatus", "response"):
			self.status.update(message.get("status") or {})
		# The full status comes in parts; only the whole of it says what the charger is doing
		if kind == "fullStatus" and not message.get("partial"):
			if not self.connected:
				logger.info("Wattpilot connected")
			self.connected, self.error = True, None
		if kind == "response":
			future = self._pending.pop(str(message.get("requestId")).removesuffix("sm"), None)
			if future is not None and not future.done():
				if message.get("success"):
					future.set_result(None)
				else:
					future.set_exception(WattpilotError("rejected"))

	async def set_value(self, key: str, value: Any) -> None:
		if not self.connected or self._socket is None:
			raise WattpilotError("unreachable")

		self._request_id += 1
		request_id = self._request_id
		message: dict[str, Any] = {"type": "setValue", "requestId": request_id, "key": key, "value": value}
		if self._secured:
			data = json.dumps(message)
			message = {
				"type": "securedMsg",
				"data": data,
				"requestId": f"{request_id}sm",
				"hmac": hmac.new(self._key, data.encode(), hashlib.sha256).hexdigest(),
			}
		future = asyncio.get_running_loop().create_future()
		self._pending[str(request_id)] = future
		try:
			await self._socket.send(json.dumps(message))
			await asyncio.wait_for(future, _COMMAND_SECONDS)
		except TimeoutError as exc:
			raise WattpilotError("no_answer") from exc
		finally:
			self._pending.pop(str(request_id), None)


async def check_login(host: str, password: str) -> None:
	"""Log in once with these details; raises WattpilotError when it cannot be done."""
	link = WattpilotLink()
	link.configure(host, password)
	try:
		async with connect(f"ws://{host}/ws", max_size=8 * 1024 * 1024, open_timeout=6) as socket:
			async with asyncio.timeout(_HANDSHAKE_SECONDS):
				await link._log_in(socket)
	except WattpilotError:
		raise
	except Exception as exc:
		raise WattpilotError("unreachable") from exc
