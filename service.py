from sqlalchemy.orm import Session, aliased
from database import SessionLocal
from sqlalchemy import and_, or_
from typing import *
from loguru import logger
from fastapi import Request, UploadFile, HTTPException, status
from fastapi.responses import RedirectResponse, StreamingResponse
import models, schemas
import boto3
import jwt
from datetime import datetime, timezone, date, time
import requests
import math
import os
import json
import random
import asyncio
from pathlib import Path
from dotenv import load_dotenv
from agents import (
    Agent,
    Runner,
    RunConfig,
    ModelSettings,
    InputGuardrail,
    OutputGuardrail,
)
import agent_session_store as store


load_dotenv()


def convert_to_datetime(date_string):
    if isinstance(date_string, datetime):
        return date_string
    if date_string is None:
        return datetime.now()
    if not date_string.strip():
        return datetime.now()
    if "T" in date_string:
        try:
            return datetime.fromisoformat(date_string.replace("Z", "+00:00"))
        except ValueError:
            date_part = date_string.split("T")[0]
            try:
                return datetime.strptime(date_part, "%Y-%m-%d")
            except ValueError:
                return datetime.now()
    else:
        # Try to determine format based on first segment
        parts = date_string.split("-")
        if len(parts[0]) == 4:
            # Likely YYYY-MM-DD format
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        # Try DD-MM-YYYY format
        try:
            return datetime.strptime(date_string, "%d-%m-%Y")
        except ValueError:
            return datetime.now()

        # Fallback: try YYYY-MM-DD if not already tried
        if len(parts[0]) != 4:
            try:
                return datetime.strptime(date_string, "%Y-%m-%d")
            except ValueError:
                return datetime.now()

        return datetime.now()


class SessionStoreAdapter:

    def load_session(self, session_id: str) -> dict:
        return store.load_session_memory(session_id)

    def save_session(self, session_id: str, data: dict) -> None:
        store.save_session_memory(session_id, data)


_memory_adapter = SessionStoreAdapter()


async def agent_create_session(body: str):
    """Start a new chat session."""
    meta = store.create_session(title=body, session_id=body)
    return meta


async def agent_get_history(session_id: str):
    """Return the human-readable message history for a session."""
    if not store.get_session(session_id):
        raise HTTPException(404, "Session not found")
    messages = store.get_chat_history(session_id)
    return {"session_id": session_id, "messages": messages}


async def _agent_generate_title(
    first_message: str, run_config: RunConfig, agent: Agent
) -> str:
    """Ask the LLM for a short 4-word session title from the first user message."""
    try:
        result = await asyncio.wait_for(
            Runner.run(
                agent,
                f"Give a 4-word title (no quotes, no punctuation) that summarises this message: {first_message[:300]}",
                run_config=run_config,
            ),
            timeout=15,
        )
        title = str(result.final_output).strip()[:60]
        return title if title else first_message[:40]
    except Exception:
        return first_message[:40]


async def get_profiles(
    request: Request,
    db: Session,
):

    query = db.query(models.Profiles)

    profiles_all = query.all()
    profiles_all = (
        [new_data.to_dict() for new_data in profiles_all]
        if profiles_all
        else profiles_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profiles_all": profiles_all},
    }
    return res


async def get_profile_analytics(
    request: Request,
    db: Session,
):

    query = db.query(models.ProfileAnalytics)

    profile_analytics_all = query.all()
    profile_analytics_all = (
        [new_data.to_dict() for new_data in profile_analytics_all]
        if profile_analytics_all
        else profile_analytics_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profile_analytics_all": profile_analytics_all},
    }
    return res


async def get_profile_analytics_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.ProfileAnalytics)
    query = query.filter(and_(models.ProfileAnalytics.id == id))

    profile_analytics_one = query.first()

    profile_analytics_one = (
        (
            profile_analytics_one.to_dict()
            if hasattr(profile_analytics_one, "to_dict")
            else vars(profile_analytics_one)
        )
        if profile_analytics_one
        else profile_analytics_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profile_analytics_one": profile_analytics_one},
    }
    return res


async def post_profile_analytics(
    request: Request,
    db: Session,
    raw_data: schemas.PostProfileAnalytics,
):
    profile_id: Union[int, float] = raw_data.profile_id
    total_views: Union[int, float] = raw_data.total_views
    total_submissions: Union[int, float] = raw_data.total_submissions
    last_viewed_at_dt: str = convert_to_datetime(raw_data.last_viewed_at_dt)
    updated_at_dt: str = convert_to_datetime(raw_data.updated_at_dt)

    record_to_be_added = {
        "profile_id": profile_id,
        "total_views": total_views,
        "updated_at_dt": updated_at_dt,
        "last_viewed_at_dt": last_viewed_at_dt,
        "total_submissions": total_submissions,
    }
    new_profile_analytics = models.ProfileAnalytics(**record_to_be_added)
    db.add(new_profile_analytics)
    db.commit()
    db.refresh(new_profile_analytics)
    profile_analytics_inserted_record = new_profile_analytics.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {
            "profile_analytics_inserted_record": profile_analytics_inserted_record
        },
    }
    return res


async def put_profile_analytics_id(
    request: Request,
    db: Session,
    raw_data: schemas.PutProfileAnalyticsId,
):
    id: str = raw_data.id
    profile_id: Union[int, float] = raw_data.profile_id
    total_views: Union[int, float] = raw_data.total_views
    total_submissions: Union[int, float] = raw_data.total_submissions
    last_viewed_at_dt: str = convert_to_datetime(raw_data.last_viewed_at_dt)
    updated_at_dt: str = convert_to_datetime(raw_data.updated_at_dt)

    query = db.query(models.ProfileAnalytics)
    query = query.filter(and_(models.ProfileAnalytics.id == id))
    profile_analytics_edited_record = query.first()

    if profile_analytics_edited_record:
        for key, value in {
            "id": id,
            "profile_id": profile_id,
            "total_views": total_views,
            "updated_at_dt": updated_at_dt,
            "last_viewed_at_dt": last_viewed_at_dt,
            "total_submissions": total_submissions,
        }.items():
            setattr(profile_analytics_edited_record, key, value)

        db.commit()

        db.refresh(profile_analytics_edited_record)

        profile_analytics_edited_record = (
            profile_analytics_edited_record.to_dict()
            if hasattr(profile_analytics_edited_record, "to_dict")
            else vars(profile_analytics_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profile_analytics_edited_record": profile_analytics_edited_record},
    }
    return res


async def get_contact_messages(
    request: Request,
    db: Session,
):

    query = db.query(models.ContactMessages)

    contact_messages_all = query.all()
    contact_messages_all = (
        [new_data.to_dict() for new_data in contact_messages_all]
        if contact_messages_all
        else contact_messages_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"contact_messages_all": contact_messages_all},
    }
    return res


async def get_contact_messages_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.ContactMessages)
    query = query.filter(and_(models.ContactMessages.id == id))

    contact_messages_one = query.first()

    contact_messages_one = (
        (
            contact_messages_one.to_dict()
            if hasattr(contact_messages_one, "to_dict")
            else vars(contact_messages_one)
        )
        if contact_messages_one
        else contact_messages_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"contact_messages_one": contact_messages_one},
    }
    return res


async def post_contact_messages(
    request: Request,
    db: Session,
    raw_data: schemas.PostContactMessages,
):
    profile_id: Union[int, float] = raw_data.profile_id
    sender_name: str = raw_data.sender_name
    sender_email: str = raw_data.sender_email
    message_body: str = raw_data.message_body
    is_read: Union[int, float] = raw_data.is_read
    submitted_at_dt: str = convert_to_datetime(raw_data.submitted_at_dt)

    record_to_be_added = {
        "is_read": is_read,
        "profile_id": profile_id,
        "sender_name": sender_name,
        "message_body": message_body,
        "sender_email": sender_email,
        "submitted_at_dt": submitted_at_dt,
    }
    new_contact_messages = models.ContactMessages(**record_to_be_added)
    db.add(new_contact_messages)
    db.commit()
    db.refresh(new_contact_messages)
    contact_messages_inserted_record = new_contact_messages.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"contact_messages_inserted_record": contact_messages_inserted_record},
    }
    return res


async def put_contact_messages_id(
    request: Request,
    db: Session,
    raw_data: schemas.PutContactMessagesId,
):
    id: str = raw_data.id
    profile_id: Union[int, float] = raw_data.profile_id
    sender_name: str = raw_data.sender_name
    sender_email: str = raw_data.sender_email
    message_body: str = raw_data.message_body
    is_read: Union[int, float] = raw_data.is_read
    submitted_at_dt: str = convert_to_datetime(raw_data.submitted_at_dt)

    query = db.query(models.ContactMessages)
    query = query.filter(and_(models.ContactMessages.id == id))
    contact_messages_edited_record = query.first()

    if contact_messages_edited_record:
        for key, value in {
            "id": id,
            "is_read": is_read,
            "profile_id": profile_id,
            "sender_name": sender_name,
            "message_body": message_body,
            "sender_email": sender_email,
            "submitted_at_dt": submitted_at_dt,
        }.items():
            setattr(contact_messages_edited_record, key, value)

        db.commit()

        db.refresh(contact_messages_edited_record)

        contact_messages_edited_record = (
            contact_messages_edited_record.to_dict()
            if hasattr(contact_messages_edited_record, "to_dict")
            else vars(contact_messages_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"contact_messages_edited_record": contact_messages_edited_record},
    }
    return res


async def delete_profile_analytics_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.ProfileAnalytics)
    query = query.filter(and_(models.ProfileAnalytics.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        profile_analytics_deleted = record_to_delete.to_dict()
    else:
        profile_analytics_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profile_analytics_deleted": profile_analytics_deleted},
    }
    return res


async def delete_contact_messages_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.ContactMessages)
    query = query.filter(and_(models.ContactMessages.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        contact_messages_deleted = record_to_delete.to_dict()
    else:
        contact_messages_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"contact_messages_deleted": contact_messages_deleted},
    }
    return res


async def get_social_links(
    request: Request,
    db: Session,
):

    query = db.query(models.SocialLinks)

    social_links_all = query.all()
    social_links_all = (
        [new_data.to_dict() for new_data in social_links_all]
        if social_links_all
        else social_links_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"social_links_all": social_links_all},
    }
    return res


async def get_social_links_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.SocialLinks)
    query = query.filter(and_(models.SocialLinks.id == id))

    social_links_one = query.first()

    social_links_one = (
        (
            social_links_one.to_dict()
            if hasattr(social_links_one, "to_dict")
            else vars(social_links_one)
        )
        if social_links_one
        else social_links_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"social_links_one": social_links_one},
    }
    return res


async def post_social_links(
    request: Request,
    db: Session,
    raw_data: schemas.PostSocialLinks,
):
    profile_id: Union[int, float] = raw_data.profile_id
    platform_name: str = raw_data.platform_name
    url: str = raw_data.url
    icon_key: str = raw_data.icon_key
    display_order: Union[int, float] = raw_data.display_order
    is_active: Union[int, float] = raw_data.is_active
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    record_to_be_added = {
        "url": url,
        "icon_key": icon_key,
        "is_active": is_active,
        "profile_id": profile_id,
        "created_at_dt": created_at_dt,
        "display_order": display_order,
        "platform_name": platform_name,
    }
    new_social_links = models.SocialLinks(**record_to_be_added)
    db.add(new_social_links)
    db.commit()
    db.refresh(new_social_links)
    social_links_inserted_record = new_social_links.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"social_links_inserted_record": social_links_inserted_record},
    }
    return res


async def put_social_links_id(
    request: Request,
    db: Session,
    raw_data: schemas.PutSocialLinksId,
):
    id: str = raw_data.id
    profile_id: Union[int, float] = raw_data.profile_id
    platform_name: str = raw_data.platform_name
    url: str = raw_data.url
    icon_key: str = raw_data.icon_key
    display_order: Union[int, float] = raw_data.display_order
    is_active: Union[int, float] = raw_data.is_active
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    query = db.query(models.SocialLinks)
    query = query.filter(and_(models.SocialLinks.id == id))
    social_links_edited_record = query.first()

    if social_links_edited_record:
        for key, value in {
            "id": id,
            "url": url,
            "icon_key": icon_key,
            "is_active": is_active,
            "profile_id": profile_id,
            "created_at_dt": created_at_dt,
            "display_order": display_order,
            "platform_name": platform_name,
        }.items():
            setattr(social_links_edited_record, key, value)

        db.commit()

        db.refresh(social_links_edited_record)

        social_links_edited_record = (
            social_links_edited_record.to_dict()
            if hasattr(social_links_edited_record, "to_dict")
            else vars(social_links_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"social_links_edited_record": social_links_edited_record},
    }
    return res


async def get_users(
    request: Request,
    db: Session,
):

    query = db.query(models.Users)

    users_all = query.all()
    users_all = (
        [new_data.to_dict() for new_data in users_all] if users_all else users_all
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"users_all": users_all},
    }
    return res


async def get_profiles_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.Profiles)
    query = query.filter(and_(models.Profiles.id == id))

    profiles_one = query.first()

    profiles_one = (
        (
            profiles_one.to_dict()
            if hasattr(profiles_one, "to_dict")
            else vars(profiles_one)
        )
        if profiles_one
        else profiles_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profiles_one": profiles_one},
    }
    return res


async def post_profiles(
    request: Request,
    db: Session,
    raw_data: schemas.PostProfiles,
):
    user_id: Union[int, float] = raw_data.user_id
    full_name: str = raw_data.full_name
    job_title: str = raw_data.job_title
    tagline: str = raw_data.tagline
    bio: str = raw_data.bio
    avatar_url: str = raw_data.avatar_url
    banner_url: str = raw_data.banner_url
    booking_widget_url: str = raw_data.booking_widget_url
    owner_email: str = raw_data.owner_email
    qr_code_url: str = raw_data.qr_code_url
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)
    updated_at_dt: str = convert_to_datetime(raw_data.updated_at_dt)

    record_to_be_added = {
        "bio": bio,
        "tagline": tagline,
        "user_id": user_id,
        "full_name": full_name,
        "job_title": job_title,
        "avatar_url": avatar_url,
        "banner_url": banner_url,
        "owner_email": owner_email,
        "qr_code_url": qr_code_url,
        "created_at_dt": created_at_dt,
        "updated_at_dt": updated_at_dt,
        "booking_widget_url": booking_widget_url,
    }
    new_profiles = models.Profiles(**record_to_be_added)
    db.add(new_profiles)
    db.commit()
    db.refresh(new_profiles)
    profiles_inserted_record = new_profiles.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profiles_inserted_record": profiles_inserted_record},
    }
    return res


async def put_profiles_id(
    request: Request,
    db: Session,
    raw_data: schemas.PutProfilesId,
):
    id: str = raw_data.id
    user_id: Union[int, float] = raw_data.user_id
    full_name: str = raw_data.full_name
    job_title: str = raw_data.job_title
    tagline: str = raw_data.tagline
    bio: str = raw_data.bio
    avatar_url: str = raw_data.avatar_url
    banner_url: str = raw_data.banner_url
    booking_widget_url: str = raw_data.booking_widget_url
    owner_email: str = raw_data.owner_email
    qr_code_url: str = raw_data.qr_code_url
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)
    updated_at_dt: str = convert_to_datetime(raw_data.updated_at_dt)

    query = db.query(models.Profiles)
    query = query.filter(and_(models.Profiles.id == id))
    profiles_edited_record = query.first()

    if profiles_edited_record:
        for key, value in {
            "id": id,
            "bio": bio,
            "tagline": tagline,
            "user_id": user_id,
            "full_name": full_name,
            "job_title": job_title,
            "avatar_url": avatar_url,
            "banner_url": banner_url,
            "owner_email": owner_email,
            "qr_code_url": qr_code_url,
            "created_at_dt": created_at_dt,
            "updated_at_dt": updated_at_dt,
            "booking_widget_url": booking_widget_url,
        }.items():
            setattr(profiles_edited_record, key, value)

        db.commit()

        db.refresh(profiles_edited_record)

        profiles_edited_record = (
            profiles_edited_record.to_dict()
            if hasattr(profiles_edited_record, "to_dict")
            else vars(profiles_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profiles_edited_record": profiles_edited_record},
    }
    return res


async def delete_social_links_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.SocialLinks)
    query = query.filter(and_(models.SocialLinks.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        social_links_deleted = record_to_delete.to_dict()
    else:
        social_links_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"social_links_deleted": social_links_deleted},
    }
    return res


async def get_users_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.id == id))

    users_one = query.first()

    users_one = (
        (users_one.to_dict() if hasattr(users_one, "to_dict") else vars(users_one))
        if users_one
        else users_one
    )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"users_one": users_one},
    }
    return res


async def post_users(
    request: Request,
    db: Session,
    raw_data: schemas.PostUsers,
):
    email: str = raw_data.email
    password: str = raw_data.password
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    record_to_be_added = {
        "email": email,
        "password": password,
        "created_at_dt": created_at_dt,
    }
    new_users = models.Users(**record_to_be_added)
    db.add(new_users)
    db.commit()
    db.refresh(new_users)
    users_inserted_record = new_users.to_dict()

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"users_inserted_record": users_inserted_record},
    }
    return res


async def put_users_id(
    request: Request,
    db: Session,
    raw_data: schemas.PutUsersId,
):
    id: str = raw_data.id
    email: str = raw_data.email
    password: str = raw_data.password
    created_at_dt: str = convert_to_datetime(raw_data.created_at_dt)

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.id == id))
    users_edited_record = query.first()

    if users_edited_record:
        for key, value in {
            "id": id,
            "email": email,
            "password": password,
            "created_at_dt": created_at_dt,
        }.items():
            setattr(users_edited_record, key, value)

        db.commit()

        db.refresh(users_edited_record)

        users_edited_record = (
            users_edited_record.to_dict()
            if hasattr(users_edited_record, "to_dict")
            else vars(users_edited_record)
        )

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"users_edited_record": users_edited_record},
    }
    return res


async def delete_users_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        users_deleted = record_to_delete.to_dict()
    else:
        users_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"users_deleted": users_deleted},
    }
    return res


async def delete_profiles_id(
    request: Request,
    db: Session,
    id: Union[int, float],
):

    query = db.query(models.Profiles)
    query = query.filter(and_(models.Profiles.id == id))

    record_to_delete = query.first()
    if record_to_delete:
        db.delete(record_to_delete)
        db.commit()
        profiles_deleted = record_to_delete.to_dict()
    else:
        profiles_deleted = record_to_delete

    res = {
        "status": 200,
        "message": "This is the default message.",
        "data": {"profiles_deleted": profiles_deleted},
    }
    return res


async def get_platform_auth_package_mayson_sso_auth_login_google(
    request: Request,
    db: Session,
):

    # define client

    try:
        import httpx

        async def google_login():
            async with httpx.AsyncClient() as client:
                headers = {
                    "Authorization": "Bearer v4.public.eyJlbWFpbF9pZCI6ICJrZXNoYXYuc2hhcm1hQG5vdm9zdGFjay5jb20iLCAidXNlcl9pZCI6ICI0NGFjNTA2NmRiODE0ZWZjYmI2ZDJlZDY1ZDRiYjk2OCIsICJvcmdfaWQiOiAiTkEiLCAic3RhdGUiOiAic2lnbnVwIiwgInJvbGVfbmFtZSI6ICJOQSIsICJyb2xlX2lkIjogIk5BIiwgInBsYW5faWQiOiAiMTAxIiwgImFjY291bnRfdmVyaWZpZWQiOiAiMSIsICJhY2NvdW50X3N0YXR1cyI6ICIwIiwgInVzZXJfbmFtZSI6ICI0NGFjNTA2NmRiODE0ZWZjYmI2ZDJlZDY1ZDRiYjk2OCIsICJzaWdudXBfcXVlc3Rpb24iOiAzLCAidG9rZW5fbGltaXQiOiBudWxsLCAidG9rZW5fdHlwZSI6ICJhY2Nlc3MiLCAiZXhwIjogMTc4MzMzMTE5NywgImV4cGlyeV90aW1lIjogMTc4MzMzMTE5N30JS2mwy8pLhSoEk--R6UB9_sXVFVdDb6pa8mJTm3YToA7BCDSNVRtLcK7vWScFkTCwvQwvmb4f0dt3oh-wPnUK",
                    "Content-Type": "application/json",
                }

                res = await client.get(
                    "https://api.beemerbenzbentley.site/sigma/api/v1/sso/auth/google/login?collection_id=coll_fd1525e1156a4727a82bdb42551b3459",
                    headers=headers,
                )

            res.raise_for_status()

            try:
                response_obj = dict(res.json())
                final_url = response_obj.get("value")
                return final_url
            except Exception as e:
                return f"https://mayson.dev/not-found?reason={str(e)}"

        return RedirectResponse(url=await google_login())
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"message": "success_response"},
    }
    return res


async def post_platform_auth_package_mayson_auth_user_login(
    request: Request,
    db: Session,
    raw_data: schemas.PostPlatformAuthPackageMaysonAuthUserLogin,
):
    email: str = raw_data.email
    password: str = raw_data.password

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.email == email))

    oneRecord = query.first()

    oneRecord = (
        (oneRecord.to_dict() if hasattr(oneRecord, "to_dict") else vars(oneRecord))
        if oneRecord
        else oneRecord
    )

    if oneRecord:
        from passlib.hash import md5_crypt

        password_hash_mayson = oneRecord["password"]
        password_valid = md5_crypt.verify(password, password_hash_mayson)
        if password_valid:
            validated_password = True
        else:
            validated_password = False
    else:
        validated_password = False

    login_status: str = "Login initiated"

    if validated_password:

        login_status = "Login success"

    else:

        raise HTTPException(status_code=401, detail="Bad credentials.")

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.email == email))

    user_record = query.first()

    user_record = (
        (
            user_record.to_dict()
            if hasattr(user_record, "to_dict")
            else vars(user_record)
        )
        if user_record
        else user_record
    )

    import jwt
    from datetime import timezone

    secret_key = """_hQYScPLUhsIeZE2q2xRaW5g5r2qgt5oKQEPKD2mJeI="""
    bs_jwt_payload = {
        "exp": int(datetime.now(timezone.utc).timestamp() + 86400),
        "data": user_record,
    }

    generated_jwt = jwt.encode(bs_jwt_payload, secret_key, algorithm="HS256")

    login_status = "Login successful"

    res = {
        "status": 200,
        "message": "Login successful",
        "data": {"jwt": generated_jwt, "login_status": login_status},
    }
    return res


async def get_platform_auth_package_mayson_sso_auth_me(
    request: Request,
    db: Session,
):

    # get auth header

    try:
        auth_header = request.headers.get("authorization")
        auth_header = (
            auth_header[7:]
            if auth_header and auth_header.lower().startswith("bearer ")
            else auth_header
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

    import jwt

    try:
        user_profile = jwt.decode(
            auth_header,
            """_hQYScPLUhsIeZE2q2xRaW5g5r2qgt5oKQEPKD2mJeI=""",
            algorithms=["HS256"],
        )
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token has expired.")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid token.")

    # profile_data = user_profile["data"]

    try:
        profile_data = user_profile["data"]
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"user_profile": profile_data},
    }
    return res


async def get_platform_auth_package_mayson_sso_auth_callback(
    request: Request,
    db: Session,
):

    user_identity: str = "i"

    user_password: str = "top_secret_area_51"

    from passlib.hash import md5_crypt

    encrypt_pass = md5_crypt.hash(user_password)

    # get user email from request

    try:
        param_obj = dict(request.query_params)

        not_found_page = "https://mayson.dev/not-found"
        user_identity = param_obj.get(
            "user_email", "no-user-identity-received-from-backend"
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.email == user_identity))
    has_a_record = query.count() > 0

    if has_a_record:
        pass

    else:

        record_to_be_added = {"email": user_identity, "password": encrypt_pass}
        new_users = models.Users(**record_to_be_added)
        db.add(new_users)
        db.commit()
        db.refresh(new_users)
        post_user_record = new_users.to_dict()

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.email == user_identity))

    user_record = query.first()

    user_record = (
        (
            user_record.to_dict()
            if hasattr(user_record, "to_dict")
            else vars(user_record)
        )
        if user_record
        else user_record
    )

    import jwt
    from datetime import timezone

    secret_key = """_hQYScPLUhsIeZE2q2xRaW5g5r2qgt5oKQEPKD2mJeI="""
    bs_jwt_payload = {
        "exp": int(datetime.now(timezone.utc).timestamp() + 86400),
        "data": user_record,
    }

    generated_jwt = jwt.encode(bs_jwt_payload, secret_key, algorithm="HS256")

    # define client

    try:
        request_token = generated_jwt or "no-generated-jwt"
        request_provider = param_obj.get("provider", "no-provider-from-backend")
        final_url = f'{param_obj.get("frontend-redirect", not_found_page)}?token={request_token}&provider={request_provider}'

        return RedirectResponse(url=final_url)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

    res = {
        "status": 200,
        "message": "The request has been successfully processed",
        "data": {"message": "success_response"},
    }
    return res


async def post_platform_auth_package_mayson_auth_user_register(
    request: Request,
    db: Session,
    raw_data: schemas.PostPlatformAuthPackageMaysonAuthUserRegister,
):
    email: str = raw_data.email
    password: str = raw_data.password

    query = db.query(models.Users)
    query = query.filter(and_(models.Users.email == email))

    existing_record = query.first()

    existing_record = (
        (
            existing_record.to_dict()
            if hasattr(existing_record, "to_dict")
            else vars(existing_record)
        )
        if existing_record
        else existing_record
    )

    if existing_record:

        raise HTTPException(status_code=400, detail="User already exists.")
    else:
        pass

    from passlib.hash import md5_crypt

    encrypt_pass = md5_crypt.hash(password)

    record_to_be_added = {"email": email, "password": encrypt_pass}
    new_users = models.Users(**record_to_be_added)
    db.add(new_users)
    db.commit()
    db.refresh(new_users)
    post_user_record = new_users.to_dict()

    res = {"status": 200, "message": "User registered successfully", "data": {}}
    return res
