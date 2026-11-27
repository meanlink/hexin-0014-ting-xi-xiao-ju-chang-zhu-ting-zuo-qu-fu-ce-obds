from fastapi import APIRouter

from domain import layout_api, profile_api, reading_api, release_api, sweep_api

router = APIRouter()
for module in (layout_api, reading_api, profile_api, release_api, sweep_api):
    router.include_router(module.router)
router.include_router(sweep_api.top_router)
