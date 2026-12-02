"""Regole della password: minimo 6 caratteri, massimo 72 byte (limite di bcrypt).

Oltre i 72 byte bcrypt 5 solleva un errore: la password va rifiutata con un
messaggio quando si sceglie, e trattata come credenziale errata al login.
"""
import pytest
from httpx import AsyncClient

from tests.conftest import create_admin_via_setup, login_client


class TestPasswordError:

    def test_minimum_six_characters(self):
        from database.user_operations import password_error
        assert "almeno 6" in password_error("12345")
        assert password_error("123456") is None

    def test_maximum_72_bytes(self):
        from database.user_operations import password_error
        assert password_error("a" * 72) is None
        assert "72 byte" in password_error("a" * 73)
        # Le lettere accentate valgono 2 byte in UTF-8
        assert password_error("à" * 36) is None
        assert "72 byte" in password_error("à" * 37)

    def test_verify_too_long_is_false_not_error(self):
        from database.user_operations import _hash_password, verify_password
        stored = _hash_password("a" * 72)
        assert verify_password("a" * 72, stored)
        assert verify_password("a" * 100, stored) is False


@pytest.mark.asyncio(loop_scope="session")
class TestPasswordRoutes:

    async def test_setup_accepts_six_characters(self, client: AsyncClient):
        resp = await create_admin_via_setup(client, password="sei666")
        assert resp.status_code == 302

    async def test_setup_rejects_over_72_bytes(self, client: AsyncClient):
        resp = await create_admin_via_setup(client, password="x" * 80)
        assert resp.status_code == 200
        assert "72 byte" in resp.text

    async def test_login_with_over_72_bytes_is_invalid_credentials(self, client: AsyncClient):
        await create_admin_via_setup(client)
        resp = await login_client(client, "admin", "x" * 100)
        assert resp.status_code == 200
        assert "Credenziali non valide" in resp.text

    async def test_change_password_rejects_over_72_bytes(self, client: AsyncClient):
        await create_admin_via_setup(client)
        resp = await client.post(
            "/auth/change-password",
            data={
                "old_password": "adminpass123",
                "new_password": "è" * 40,
                "new_password_confirm": "è" * 40,
            },
        )
        assert resp.status_code == 200
        assert "72 byte" in resp.text

    async def test_change_password_with_too_long_old_password(self, client: AsyncClient):
        await create_admin_via_setup(client)
        resp = await client.post(
            "/auth/change-password",
            data={
                "old_password": "x" * 100,
                "new_password": "nuova123",
                "new_password_confirm": "nuova123",
            },
        )
        assert resp.status_code == 200
        assert "non è corretta" in resp.text

    async def test_admin_creates_user_with_six_characters(self, client: AsyncClient):
        await create_admin_via_setup(client)
        resp = await client.post(
            "/admin/users/create",
            data={"username": "sei", "email": "sei@test.com", "password": "sei666", "role": "user"},
            follow_redirects=False,
        )
        assert resp.status_code == 302
        resp = await login_client(client, "sei", "sei666")
        assert resp.status_code == 302
