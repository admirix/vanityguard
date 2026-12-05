import discord
import os
import time
import aiosqlite
import aiohttp
import asyncio
from discord.ext import commands, tasks
from discord import app_commands
from dotenv import load_dotenv

load_dotenv()
TOKEN = os.getenv("DISCORD_TOKEN")
USER_TOKEN = os.getenv("USER_TOKEN")
DB_NAME = "vanity_config.db"
BRAND_COLOR = discord.Color.from_str("#2b2d31")

API_PACE_SECONDS = 1.5
AUTO_CHECK_COOLDOWN = 120      # Seconds before re-checking the same user on chat activity
WATCHLIST_DURATION = 3600      # Auto-watch recently revoked users for 60 minutes

# Runtime state
config_cache: dict[int, tuple | None] = {}
active_scans: set[int] = set()
pending_removals: dict[tuple[int, int], asyncio.Task] = {}
recently_revoked: dict[tuple[int, int], float] = {}
check_cooldowns: dict[tuple[int, int], float] = {}

# Shared API pacing & background auto-check queue
bio_api_lock = asyncio.Lock()
last_bio_request = 0.0
rate_limit_until = 0.0
auto_check_queue: asyncio.Queue[tuple[int, int]] = asyncio.Queue(maxsize=250)


# --- ASYNC DATABASE FUNCTIONS ---
async def init_db():
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute('''
            CREATE TABLE IF NOT EXISTS server_config (
                guild_id INTEGER PRIMARY KEY,
                role_id INTEGER,
                keyword TEXT,
                log_channel_id INTEGER
            )
        ''')
        await db.commit()


async def get_config(guild_id: int):
    if guild_id in config_cache:
        return config_cache[guild_id]
    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute(
            'SELECT role_id, keyword, log_channel_id FROM server_config WHERE guild_id = ?',
            (guild_id,)
        ) as cursor:
            row = await cursor.fetchone()
            config_cache[guild_id] = row
            return row


async def update_config(guild_id: int, column: str, value):
    if column not in {"role_id", "keyword", "log_channel_id"}:
        raise ValueError(f"Invalid config column: {column}")
    async with aiosqlite.connect(DB_NAME) as db:
        async with db.execute('SELECT guild_id FROM server_config WHERE guild_id = ?', (guild_id,)) as cursor:
            if await cursor.fetchone() is None:
                await db.execute('INSERT INTO server_config (guild_id) VALUES (?)', (guild_id,))
        await db.execute(f'UPDATE server_config SET {column} = ? WHERE guild_id = ?', (value, guild_id))
        await db.commit()
    config_cache.pop(guild_id, None)


# --- BIO FETCHER (NON-BLOCKING COOLDOWN & CLOUDFLARE-SAFE) ---
async def fetch_user_bio(
    session: aiohttp.ClientSession,
    user_id: int,
    guild_id: int,
    retries: int = 2,
    is_manual: bool = False
) -> str | None:
    global last_bio_request, rate_limit_until

    if not USER_TOKEN:
        print("ERROR: USER_TOKEN is missing from .env")
        return None

    url = f"https://discord.com/api/v9/users/{user_id}/profile?with_mutual_guilds=false&guild_id={guild_id}"
    headers = {
        "Authorization": USER_TOKEN,
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }
    timeout = aiohttp.ClientTimeout(total=10)

    for _ in range(retries + 1):
        wait_for_rl = rate_limit_until - time.monotonic()
        if wait_for_rl > 0:
            if is_manual and wait_for_rl > 10:
                print(f"Manual check skipped: rate-limit cooldown has {int(wait_for_rl)}s left.")
                return None
            await asyncio.sleep(wait_for_rl)

        retry_sleep = 0.0
        async with bio_api_lock:
            # Re-check inside lock in case another coroutine just hit a 429
            inner_wait = rate_limit_until - time.monotonic()
            if inner_wait > 0:
                retry_sleep = inner_wait
            else:
                elapsed = time.monotonic() - last_bio_request
                if elapsed < API_PACE_SECONDS:
                    await asyncio.sleep(API_PACE_SECONDS - elapsed)

                try:
                    async with session.get(url, headers=headers, timeout=timeout) as resp:
                        last_bio_request = time.monotonic()

                        if resp.status == 200:
                            data = await resp.json()
                            user_bio = data.get("user", {}).get("bio", "") or ""
                            profile_bio = data.get("user_profile", {}).get("bio", "") or ""
                            guild_bio = data.get("guild_member_profile", {}).get("bio", "") or ""
                            return f"{user_bio} {profile_bio} {guild_bio}".lower()

                        if resp.status == 429:
                            retry_after = 60.0
                            retry_header = resp.headers.get("Retry-After")
                            if retry_header:
                                try:
                                    retry_after = float(retry_header)
                                except ValueError:
                                    retry_after = 60.0
                            elif resp.content_type == "application/json":
                                data = await resp.json()
                                retry_after = float(data.get("retry_after", 10))

                            retry_sleep = retry_after + 1.0
                            rate_limit_until = time.monotonic() + retry_sleep
                            print(f"Rate limited (429). Cooling down for {retry_after:.1f}s...")
                        else:
                            print(f"Bio fetch failed ({resp.status}) for user {user_id}")
                            return None
                except Exception as e:
                    print(f"Exception fetching bio for {user_id}: {e}")
                    return None

        # Always sleep OUTSIDE bio_api_lock so other tasks never deadlock
        if retry_sleep > 0:
            if is_manual and retry_sleep > 10:
                return None
            await asyncio.sleep(retry_sleep)

    return None


async def grant_vanity_role(
    member: discord.Member,
    role: discord.Role,
    log_channel: discord.TextChannel | None,
    reason_text: str
) -> bool:
    key = (member.guild.id, member.id)
    task = pending_removals.pop(key, None)
    if task:
        task.cancel()

    if role in member.roles:
        return False

    try:
        await member.add_roles(role)
        recently_revoked.pop(key, None)
        if log_channel:
            embed = discord.Embed(
                title="Enrollment Authorized",
                description=f"{member.mention} {reason_text}",
                color=discord.Color.green()
            )
            embed.set_author(
                name=member.display_name,
                icon_url=member.display_avatar.url if member.display_avatar else None
            )
            await log_channel.send(embed=embed)
        return True
    except discord.Forbidden:
        return False


# --- BOT INITIALIZATION ---
class VanityBot(commands.AutoShardedBot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.members = True
        intents.presences = True
        intents.message_content = True
        super().__init__(command_prefix="!", intents=intents)
        self.http_session: aiohttp.ClientSession | None = None
        self.auto_worker_task: asyncio.Task | None = None
        self.synced = False

    async def setup_hook(self):
        await init_db()
        self.http_session = aiohttp.ClientSession()
        self.tree.add_command(vanity_group)
        self.tree.on_error = self.on_app_command_error
        self.auto_worker_task = asyncio.create_task(auto_check_worker())
        bio_recheck_loop.start()
        watchlist_recheck_loop.start()

    async def close(self):
        bio_recheck_loop.cancel()
        watchlist_recheck_loop.cancel()
        if self.auto_worker_task:
            self.auto_worker_task.cancel()
        for task in list(pending_removals.values()):
            task.cancel()
        pending_removals.clear()
        if self.http_session and not self.http_session.closed:
            await self.http_session.close()
        await super().close()

    async def on_app_command_error(self, interaction: discord.Interaction, error: app_commands.AppCommandError):
        if isinstance(error, app_commands.MissingPermissions):
            msg = "⛔ You require Administrator permissions to configure this system."
        else:
            print(f"Error handling slash command: {error}")
            msg = "⚠️ An internal system error occurred. Check the bot console for details."

        try:
            if interaction.response.is_done():
                await interaction.followup.send(msg, ephemeral=True)
            else:
                await interaction.response.send_message(msg, ephemeral=True)
        except discord.HTTPException:
            pass


bot = VanityBot()
vanity_group = app_commands.Group(name="vanity", description="Configure the Vanity Bio Rewards System")


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user.name} - Bio Scanner Production Server Active!")
    if bot.synced:
        return
    try:
        await bot.tree.sync()
        for guild in bot.guilds:
            bot.tree.clear_commands(guild=guild)
            await bot.tree.sync(guild=guild)
        bot.synced = True
        print("✅ Global and server commands synced.")
    except Exception as e:
        print(f"Sync error: {e}")


@bot.command(name="sync")
@commands.has_permissions(administrator=True)
async def forcesync(ctx):
    await bot.tree.sync()
    bot.tree.clear_commands(guild=ctx.guild)
    await bot.tree.sync(guild=ctx.guild)
    await ctx.send("✅ Commands synced. Press `Ctrl + R` in Discord to refresh.")


# --- AUTO-GRANT WORKER & ACTIVITY LISTENERS ---
def enqueue_auto_check(guild_id: int, member_id: int):
    now = time.monotonic()
    # Skip queueing background checks while cooling down from a 429
    if rate_limit_until > now:
        return

    key = (guild_id, member_id)
    if now - check_cooldowns.get(key, 0.0) < AUTO_CHECK_COOLDOWN:
        return
    check_cooldowns[key] = now
    try:
        auto_check_queue.put_nowait(key)
    except asyncio.QueueFull:
        pass


async def auto_check_worker():
    await bot.wait_until_ready()
    while True:
        guild_id, member_id = await auto_check_queue.get()
        try:
            guild = bot.get_guild(guild_id)
            if not guild:
                continue

            config = await get_config(guild_id)
            if not config or not config[0] or not config[1]:
                continue

            role_id, keywords, log_channel_id = config
            role = guild.get_role(role_id)
            member = guild.get_member(member_id)
            if not role or not member or member.bot or role in member.roles:
                continue

            word_list = [w.strip() for w in keywords.split(",") if w.strip()]
            bio_text = await fetch_user_bio(bot.http_session, member.id, guild.id)
            if bio_text is None:
                continue

            if any(word in bio_text for word in word_list):
                log_channel = guild.get_channel(log_channel_id) if log_channel_id else None
                await grant_vanity_role(member, role, log_channel, "added the vanity keyword to their bio (auto-detected).")
        except Exception as e:
            print(f"Auto-check worker error: {e}")
        finally:
            auto_check_queue.task_done()


@bot.listen("on_message")
async def on_member_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return

    config = await get_config(message.guild.id)
    if not config or not config[0] or not config[1]:
        return

    role = message.guild.get_role(config[0])
    if not role or not isinstance(message.author, discord.Member):
        return

    if role not in message.author.roles:
        enqueue_auto_check(message.guild.id, message.author.id)


@bot.listen("on_member_update")
async def on_member_profile_change(before: discord.Member, after: discord.Member):
    if after.bot:
        return

    config = await get_config(after.guild.id)
    if not config or not config[0] or not config[1]:
        return

    role = after.guild.get_role(config[0])
    if role and role not in after.roles:
        enqueue_auto_check(after.guild.id, after.id)


# --- 5-MINUTE GRACE PERIOD & BIO RE-CHECK LOOP ---
async def remove_bio_after_grace(
    guild: discord.Guild,
    member_id: int,
    role_id: int,
    word_list: list[str],
    log_channel_id: int | None
):
    key = (guild.id, member_id)
    try:
        await asyncio.sleep(300)  # 5-minute grace period

        member = guild.get_member(member_id)
        role = guild.get_role(role_id)
        if not member or not role or role not in member.roles:
            return

        bio_text = await fetch_user_bio(bot.http_session, member.id, guild.id)
        if bio_text is None:
            return  # Never remove a role on API failure

        if any(word in bio_text for word in word_list):
            return  # Keyword restored in time

        await member.remove_roles(role)
        # Watch user for 60 min & clear chat cooldown so re-adding restores the role smoothly
        recently_revoked[key] = time.monotonic() + WATCHLIST_DURATION
        check_cooldowns.pop(key, None)

        if log_channel_id:
            log_channel = guild.get_channel(log_channel_id)
            if log_channel:
                embed = discord.Embed(
                    title="Revocation Authorized",
                    description=f"{member.mention} did not restore the vanity keyword in their bio within 5 minutes.",
                    color=discord.Color.red()
                )
                embed.set_author(
                    name=member.display_name,
                    icon_url=member.display_avatar.url if member.display_avatar else None
                )
                await log_channel.send(embed=embed)
    except discord.Forbidden:
        pass
    except Exception as e:
        print(f"Grace period error for {member_id}: {e}")
    finally:
        pending_removals.pop(key, None)


@tasks.loop(minutes=5)
async def bio_recheck_loop():
    for guild in bot.guilds:
        config = await get_config(guild.id)
        if not config or not config[0] or not config[1]:
            continue

        role_id, keywords, log_channel_id = config
        role = guild.get_role(role_id)
        if not role:
            continue

        word_list = [w.strip() for w in keywords.split(",") if w.strip()]

        for member in list(role.members):
            if member.bot:
                continue

            key = (guild.id, member.id)
            bio_text = await fetch_user_bio(bot.http_session, member.id, guild.id)
            if bio_text is None:
                continue

            has_vanity = any(word in bio_text for word in word_list)

            if has_vanity:
                task = pending_removals.pop(key, None)
                if task:
                    task.cancel()
            elif key not in pending_removals:
                try:
                    await member.send(
                        f"⚠️ You removed the vanity keyword from your bio in **{guild.name}**. "
                        f"Add it back within **5 minutes** to keep your **{role.name}** role."
                    )
                except discord.Forbidden:
                    pass

                pending_removals[key] = asyncio.create_task(
                    remove_bio_after_grace(guild, member.id, role.id, word_list, log_channel_id)
                )


@bio_recheck_loop.before_loop
async def before_bio_recheck():
    await bot.wait_until_ready()


# --- RECENTLY-REVOKED WATCHLIST LOOP (AUTO-RESTORES ROLE EVERY 2 MIN) ---
@tasks.loop(minutes=2)
async def watchlist_recheck_loop():
    now = time.monotonic()
    for key, expires_at in list(recently_revoked.items()):
        if now >= expires_at:
            recently_revoked.pop(key, None)
            continue

        guild_id, member_id = key
        guild = bot.get_guild(guild_id)
        if not guild:
            recently_revoked.pop(key, None)
            continue

        config = await get_config(guild_id)
        if not config or not config[0] or not config[1]:
            continue

        role_id, keywords, log_channel_id = config
        role = guild.get_role(role_id)
        member = guild.get_member(member_id)
        if not role or not member or role in member.roles:
            recently_revoked.pop(key, None)
            continue

        word_list = [w.strip() for w in keywords.split(",") if w.strip()]
        bio_text = await fetch_user_bio(bot.http_session, member.id, guild.id)
        if bio_text is None:
            continue

        if any(word in bio_text for word in word_list):
            log_channel = guild.get_channel(log_channel_id) if log_channel_id else None
            await grant_vanity_role(member, role, log_channel, "restored the vanity keyword to their bio.")


@watchlist_recheck_loop.before_loop
async def before_watchlist_recheck():
    await bot.wait_until_ready()


# --- BACKGROUND MASS SCAN WORKER ---
async def _run_scanall(guild: discord.Guild, channel: discord.TextChannel, role: discord.Role, word_list: list[str]):
    granted, removed, failed_fetches, errors = 0, 0, 0, 0

    try:
        for member in list(guild.members):
            if member.bot:
                continue

            bio_text = await fetch_user_bio(bot.http_session, member.id, guild.id)
            if bio_text is None:
                failed_fetches += 1
                continue

            has_vanity = any(word in bio_text for word in word_list)

            if has_vanity and role not in member.roles:
                try:
                    await member.add_roles(role)
                    granted += 1
                except discord.Forbidden:
                    errors += 1
            elif not has_vanity and role in member.roles:
                try:
                    await member.remove_roles(role)
                    removed += 1
                except discord.Forbidden:
                    errors += 1

        embed = discord.Embed(title="Server-Wide Bio Audit Complete", color=BRAND_COLOR)
        embed.add_field(name="Role Enrollments", value=f"✅ `{granted}` granted", inline=True)
        embed.add_field(name="Role Revocations", value=f"⚠️ `{removed}` removed", inline=True)
        if failed_fetches > 0:
            embed.add_field(name="Skipped (API Errors)", value=f"⏭️ `{failed_fetches}` skipped", inline=True)
        if errors > 0:
            embed.add_field(name="Permission Failures", value=f"❌ `{errors}` skipped", inline=False)

        try:
            await channel.send(embed=embed)
        except discord.Forbidden:
            print(f"Scan complete in {guild.name}: +{granted} / -{removed} (missing permission to send in channel)")
    finally:
        active_scans.discard(guild.id)


# --- CONFIGURATION COMMANDS ---
@vanity_group.command(name="reward", description="Set the role awarded for supporting the server")
@app_commands.checks.has_permissions(administrator=True)
async def vanity_reward(interaction: discord.Interaction, role: discord.Role):
    await update_config(interaction.guild.id, 'role_id', role.id)
    embed = discord.Embed(title="Configuration Updated", description=f"✅ **Reward Role** set to {role.mention}.", color=discord.Color.green())
    await interaction.response.send_message(embed=embed, ephemeral=True)


@vanity_group.command(name="add_word", description="Add a new keyword or link to track in bios")
@app_commands.checks.has_permissions(administrator=True)
async def vanity_add_word(interaction: discord.Interaction, keyword: str):
    config = await get_config(interaction.guild.id)
    current_words = config[1] if config and config[1] else ""
    word_list = [w.strip() for w in current_words.split(",") if w.strip()]

    new_word = keyword.lower().strip()
    if new_word in word_list:
        await interaction.response.send_message(f"⚠️ Already tracking `{new_word}`.", ephemeral=True)
        return

    word_list.append(new_word)
    await update_config(interaction.guild.id, 'keyword', ",".join(word_list))
    await interaction.response.send_message(f"✅ Now tracking `{new_word}` in user bios.", ephemeral=True)


@vanity_group.command(name="remove_word", description="Remove a keyword from the active tracking list")
@app_commands.checks.has_permissions(administrator=True)
async def vanity_remove_word(interaction: discord.Interaction, keyword: str):
    config = await get_config(interaction.guild.id)
    current_words = config[1] if config and config[1] else ""
    word_list = [w.strip() for w in current_words.split(",") if w.strip()]

    target_word = keyword.lower().strip()
    if target_word in word_list:
        word_list.remove(target_word)
        await update_config(interaction.guild.id, 'keyword', ",".join(word_list))
        await interaction.response.send_message(f"✅ Removed `{target_word}` from the tracker.", ephemeral=True)
    else:
        await interaction.response.send_message(f"❌ `{target_word}` is not currently being tracked.", ephemeral=True)


@vanity_group.command(name="log", description="Designate a channel for automated audit logs")
@app_commands.checks.has_permissions(administrator=True)
async def vanity_log(interaction: discord.Interaction, channel: discord.TextChannel):
    await update_config(interaction.guild.id, 'log_channel_id', channel.id)
    await interaction.response.send_message(f"✅ Audit logs will now be routed to {channel.mention}.", ephemeral=True)


@vanity_group.command(name="list", description="View the current configuration dashboard")
@app_commands.checks.has_permissions(administrator=True)
async def vanity_list(interaction: discord.Interaction):
    config = await get_config(interaction.guild.id)
    if not config:
        await interaction.response.send_message("❌ The Vanity Rewards System has not been configured.", ephemeral=True)
        return

    role_id, keywords, log_channel_id = config
    word_display = "\n".join([f"• `{w}`" for w in keywords.split(",") if w.strip()]) if keywords else "*No keywords assigned*"

    embed = discord.Embed(title="Vanity Bio Rewards Dashboard", color=BRAND_COLOR)
    embed.add_field(name="Tracked Keywords", value=word_display, inline=False)
    embed.add_field(name="Reward Tier", value=f"<@&{role_id}>" if role_id else "*Pending Setup*", inline=True)
    embed.add_field(name="Audit Log Channel", value=f"<#{log_channel_id}>" if log_channel_id else "*Pending Setup*", inline=True)
    embed.set_footer(text=f"Server ID: {interaction.guild.id}")

    await interaction.response.send_message(embed=embed, ephemeral=True)


@vanity_group.command(name="help", description="Access the system documentation")
async def vanity_help(interaction: discord.Interaction):
    embed = discord.Embed(
        title="Vanity Bio System Documentation",
        description="Automatically verify member bios and manage vanity reward roles.",
        color=BRAND_COLOR
    )
    embed.add_field(name="🛡️ Administrator Setup", value=(
        "`/vanity add_word` — Register a link or phrase to track\n"
        "`/vanity remove_word` — Delete a tracked phrase\n"
        "`/vanity reward` — Link the system to a Discord Role\n"
        "`/vanity log` — Designate an output channel for logs\n"
        "`/vanity list` — Access the configuration dashboard\n"
        "`/vanity scanall` — Perform a paced server-wide bio audit"
    ), inline=False)
    embed.add_field(name="👥 User Commands", value=(
        "`/vanity check` — Instantly claim or verify your bio vanity role"
    ), inline=False)
    embed.add_field(name="⚡ Automatic Detection", value=(
        "Members automatically receive the role when they send a message after adding the keyword to their bio. "
        "Removing the keyword triggers a 5-minute DM grace period."
    ), inline=False)
    embed.add_field(name="⚠️ Role Hierarchy", value="Place the bot's role **above** the reward role in Server Settings.", inline=False)
    await interaction.response.send_message(embed=embed)


# --- UTILITY COMMANDS ---
@vanity_group.command(name="check", description="Verify a member's bio for vanity keywords")
@app_commands.describe(member="The profile to query (leave blank for yourself)")
async def vanity_check(interaction: discord.Interaction, member: discord.Member = None):
    await interaction.response.defer()

    config = await get_config(interaction.guild.id)
    if not config or not config[0] or not config[1]:
        await interaction.followup.send("❌ The system requires configuration before processing requests.", ephemeral=True)
        return

    role_id, keywords, log_channel_id = config
    word_list = [w.strip() for w in keywords.split(",") if w.strip()]

    user_to_check = member or interaction.user
    try:
        target = interaction.guild.get_member(user_to_check.id) or await interaction.guild.fetch_member(user_to_check.id)
    except discord.NotFound:
        await interaction.followup.send("❌ That member is no longer in this server.", ephemeral=True)
        return

    if target.bot:
        await interaction.followup.send("❌ Bots cannot be verified for vanity roles.", ephemeral=True)
        return

    role = interaction.guild.get_role(role_id)
    log_channel = interaction.guild.get_channel(log_channel_id) if log_channel_id else None

    if not role:
        await interaction.followup.send("❌ System Error: The linked reward role has been deleted.", ephemeral=True)
        return

    bio_text = await fetch_user_bio(bot.http_session, target.id, interaction.guild.id, is_manual=True)
    if bio_text is None:
        remaining = int(max(0, rate_limit_until - time.monotonic()))
        if remaining > 0:
            await interaction.followup.send(f"⏳ Bio scanner is cooling down for ~{remaining}s due to Discord rate limits. Try again shortly.", ephemeral=True)
        else:
            await interaction.followup.send("⚠️ Could not fetch that user's bio right now. Check the bot console for status errors (401/403).", ephemeral=True)
        return

    has_vanity = any(word in bio_text for word in word_list)

    if has_vanity:
        task = pending_removals.pop((interaction.guild.id, target.id), None)
        if task:
            task.cancel()

        if role not in target.roles:
            granted = await grant_vanity_role(target, role, log_channel, "verified their bio keyword.")
            if granted:
                await interaction.followup.send(f"✅ **Eligibility Confirmed:** {target.mention} has the vanity keyword in their bio. Role assigned.")
            else:
                await interaction.followup.send("❌ Error: I lack permission to assign that role.")
        else:
            await interaction.followup.send(f"ℹ️ **Status Active:** {target.mention} already holds the role.")
    else:
        if role in target.roles:
            try:
                await target.remove_roles(role)
                key = (interaction.guild.id, target.id)
                recently_revoked[key] = time.monotonic() + WATCHLIST_DURATION
                check_cooldowns.pop(key, None)
                await interaction.followup.send(f"⚠️ **Eligibility Lost:** {target.mention} removed the keyword from their bio. Role revoked.")
                if log_channel:
                    embed = discord.Embed(title="Revocation Authorized", description=f"{target.mention} no longer has the keyword in their bio.", color=discord.Color.red())
                    embed.set_author(name=target.display_name, icon_url=target.display_avatar.url if target.display_avatar else None)
                    await log_channel.send(embed=embed)
            except discord.Forbidden:
                await interaction.followup.send("❌ Error: I lack permission to remove that role.")
        else:
            await interaction.followup.send(f"❌ **Status Inactive:** {target.mention} does not have the keyword in their bio.")


@vanity_group.command(name="scanall", description="Perform a paced server-wide bio audit")
@app_commands.checks.has_permissions(administrator=True)
async def scanall(interaction: discord.Interaction):
    if interaction.guild.id in active_scans:
        await interaction.response.send_message("⏳ A background bio audit is already running in this server.", ephemeral=True)
        return

    config = await get_config(interaction.guild.id)
    if not config or not config[0] or not config[1]:
        await interaction.response.send_message("❌ Error: System lacks sufficient configuration data.", ephemeral=True)
        return

    role_id, keywords, _ = config
    role = interaction.guild.get_role(role_id)
    word_list = [w.strip() for w in keywords.split(",") if w.strip()]

    if not role:
        await interaction.response.send_message("❌ Error: The linked reward role could not be located.", ephemeral=True)
        return

    active_scans.add(interaction.guild.id)
    human_count = sum(1 for m in interaction.guild.members if not m.bot)
    est_mins = max(1, round((human_count * API_PACE_SECONDS) / 60))

    await interaction.response.send_message(
        f"🔍 **Background bio audit started** for `{human_count}` members (~{est_mins} min). "
        f"I will post the summary in this channel once it finishes.",
        ephemeral=True
    )

    asyncio.create_task(_run_scanall(interaction.guild, interaction.channel, role, word_list))


if __name__ == "__main__":
    if not TOKEN:
        raise RuntimeError("DISCORD_TOKEN is missing from .env")
    bot.run(TOKEN)