from telethon.sessions import StringSession
from telethon.sync import TelegramClient


def generate_session():
    print("=== Telethon StringSession Generator ===")
    api_id_raw = input("Enter your API_ID (from my.telegram.org): ").strip()
    if not api_id_raw.isdigit():
        print("Error: API_ID must be numeric.")
        return

    api_id = int(api_id_raw)
    api_hash = input("Enter your API_HASH: ").strip()

    with TelegramClient(StringSession(), api_id, api_hash) as client:
        session_str = client.session.save()
        print("\n✅ Login successful! Copy your SESSION_STRING below:\n")
        print(session_str)
        print("\n⚠️ Keep this string private—anyone with it can access your Telegram session.")

        # Also send a copy to your Telegram 'Saved Messages' for easy mobile/server copy
        client.send_message(
            "me",
            f"🔐 **Telethon SESSION_STRING:**\n\n`{session_str}`",
            parse_mode="md",
        )
        print("📩 A copy was also sent to your Telegram Saved Messages.")


if __name__ == "__main__":
    generate_session()
