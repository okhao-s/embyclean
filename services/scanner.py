import hashlib
import json
import logging
import os
import re
from decimal import Decimal, ROUND_HALF_UP
from sqlalchemy import func
from core.db import MediaItem, IgnoredItem, get_conf

logger = logging.getLogger("EmbyCleaner.scanner")

MODE_MAP = {
    "av": "番号查重",
    "smart": "TMDB查重",
    "size": "同大查重",
    "duration": "时长查重",
    "noposter": "缺失封面",
    "tiny": "极小文件"
}

RE_UC = re.compile(r'[-_. ]uc$', re.I)
RE_U = re.compile(r'[-_. ]u$', re.I)
RE_C = re.compile(r'([-_. ]c|[-_. ]ch|chinese|中字|sub|字幕)$', re.I)
RE_AV = re.compile(r'([a-zA-Z]{2,5})[-_]?(\d{3,5})')

def decorate_media_flags(path: str, name: str):
    base = os.path.splitext(os.path.basename(path))[0]
    uc = bool(RE_UC.search(base or name))
    u = False if uc else bool(RE_U.search(base or name))
    c = False if (uc or u) else bool(RE_C.search(base or name))
    return c, uc, u

def _created_key(item):
    return getattr(item, 'date_created', '') or ''

def _sort_items_by_created_asc(items):
    # 组内按入库时间升序：入库早的在上；缺入库时间的排最后
    items.sort(key=lambda x: (_created_key(x) == '', _created_key(x),
                              getattr(x, 'size', 0) or 0, getattr(x, 'id', 0) or 0))
    return items


def _sort_grouped_by_created_asc(grouped):
    # 分组按「组内最早入库时间」升序；没有时间的组排最后
    def group_key(group):
        items = group.get('items', []) or []
        dates = [d for d in (_created_key(x) for x in items) if d]
        earliest = min(dates) if dates else ''
        return (earliest == '', earliest, group.get('title', ''))
    grouped.sort(key=group_key)
    return grouped

def _dir_key(path: str):
    raw = (path or '').replace('\\', '/')
    normalized = os.path.normpath(raw)
    return os.path.dirname(normalized)


def _normalize_duration_scope(scope: str):
    value = str(scope or 'dir').strip().lower()
    return 'library' if value == 'library' else 'dir'


def _normalize_duration_precision(precision: str):
    value = str(precision or 'second').strip().lower()
    return 'centisecond' if value in {'centisecond', '2dp', 'two-decimals', 'decimal2'} else 'second'


def _duration_precision_label(precision: str):
    return '两位小数' if _normalize_duration_precision(precision) == 'centisecond' else '整秒'


def _duration_quantize_pattern(precision: str):
    return Decimal('0.01') if _normalize_duration_precision(precision) == 'centisecond' else Decimal('1')


def _duration_group_key(duration, precision: str = 'second'):
    value = Decimal(str(duration or 0))
    return value.quantize(_duration_quantize_pattern(precision), rounding=ROUND_HALF_UP)


def _format_duration_group_key(duration_key: Decimal, precision: str = 'second'):
    return format(duration_key, '.2f') if _normalize_duration_precision(precision) == 'centisecond' else format(duration_key, '.0f')


def _duration_scope_label(scope: str):
    return '同库' if _normalize_duration_scope(scope) == 'library' else '同目录'


def _duration_bucket_key(item, scope: str):
    scope = _normalize_duration_scope(scope)
    if scope == 'library':
        return f"library:{getattr(item, 'library_id', '') or '_unknown'}"
    return _dir_key(getattr(item, 'path', ''))


def _duration_bucket_title(bucket_key: str, scope: str):
    scope = _normalize_duration_scope(scope)
    if scope == 'library':
        return f"📚 库 {bucket_key.split(':', 1)[1] if bucket_key.startswith('library:') else (bucket_key or '_unknown')}"
    return f"📁 {bucket_key or '/'}"


def _duration_group_signature(bucket_key: str, duration_key: Decimal, items, scope: str, precision: str = 'second'):
    scope = _normalize_duration_scope(scope)
    precision = _normalize_duration_precision(precision)
    member_ids = sorted(str(getattr(item, 'emby_id', '') or '') for item in items if getattr(item, 'emby_id', ''))
    payload = {
        'scope': 'duration-group-v3',
        'duration_scope': scope,
        'duration_precision': precision,
        'bucket_key': bucket_key or ('/' if scope == 'dir' else 'library:_unknown'),
        'duration_key': _format_duration_group_key(duration_key, precision),
        'member_ids': member_ids,
    }
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    digest = hashlib.sha1(encoded.encode('utf-8')).hexdigest()
    return f"duration-group-v3:{digest}"


def _group_duration_duplicates(items, ignored_group_keys=None, scope: str = 'dir', precision: str = 'second'):
    scope = _normalize_duration_scope(scope)
    precision = _normalize_duration_precision(precision)
    ignored_group_keys = set(ignored_group_keys or [])
    grouped_items = {}
    for item in items:
        bucket_key = _duration_bucket_key(item, scope)
        grouped_items.setdefault(bucket_key, []).append(item)

    grouped = []
    for bucket_key, bucket_items in grouped_items.items():
        by_duration = {}
        for item in bucket_items:
            duration = getattr(item, 'duration', 0) or 0
            duration_key = _duration_group_key(duration, precision)
            by_duration.setdefault(duration_key, []).append(item)

        bucket_title = _duration_bucket_title(bucket_key, scope)
        for duration_key, duration_items in by_duration.items():
            if len(duration_items) > 1:
                group_key = _duration_group_signature(bucket_key, duration_key, duration_items, scope, precision)
                if group_key in ignored_group_keys:
                    continue
                grouped.append({
                    "title": f"⏱️ {_format_duration_group_key(duration_key, precision)} 秒 · {bucket_title}",
                    "items": duration_items,
                    "group_key": group_key,
                    "ignore_scope": "group",
                    "group_meta": {
                        "duration_scope": scope,
                        "duration_scope_label": _duration_scope_label(scope),
                        "duration_precision": precision,
                        "duration_precision_label": _duration_precision_label(precision),
                        "bucket_key": bucket_key,
                        "bucket_title": bucket_title,
                        "dir_key": bucket_key if scope == 'dir' else '',
                        "library_id": (bucket_key.split(':', 1)[1] if scope == 'library' and bucket_key.startswith('library:') else ''),
                        "duration_key": _format_duration_group_key(duration_key, precision),
                        "member_count": len(duration_items),
                    }
                })
    return grouped


def _duration_candidate_duration_keys_query(db, precision: str = 'second', lib_ids=None, ignored_emby_ids=None):
    precision = _normalize_duration_precision(precision)
    multiplier = 100.0 if precision == 'centisecond' else 1.0
    duration_key_expr = func.round(MediaItem.duration * multiplier, 0) / multiplier
    q = db.query(duration_key_expr.label('duration_key')).filter(MediaItem.duration > 0.1)
    if lib_ids:
        q = q.filter(MediaItem.library_id.in_(lib_ids))
    # 与取数一致的忽略筛选：否则「两条忽略一条」仍会进候选，最后剩单条分组
    if ignored_emby_ids:
        q = q.filter(~MediaItem.emby_id.in_(ignored_emby_ids))
    return q.group_by(duration_key_expr).having(func.count(MediaItem.id) > 1)


def _duration_candidate_items_query(db, ignored_emby_ids, precision: str = 'second', lib_ids=None):
    precision = _normalize_duration_precision(precision)
    candidate_duration_keys = _duration_candidate_duration_keys_query(db, precision, lib_ids, ignored_emby_ids).subquery()
    multiplier = 100.0 if precision == 'centisecond' else 1.0
    duration_key_expr = func.round(MediaItem.duration * multiplier, 0) / multiplier
    q = db.query(MediaItem).join(
        candidate_duration_keys,
        candidate_duration_keys.c.duration_key == duration_key_expr
    )
    if ignored_emby_ids:
        q = q.filter(~MediaItem.emby_id.in_(ignored_emby_ids))
    if lib_ids:
        q = q.filter(MediaItem.library_id.in_(lib_ids))
    return q.filter(MediaItem.duration > 0.1)

def perform_internal_scan(db, mode, lib_str="", param_s="100", param_d="0", duration_scope="dir", duration_precision="second"):
    lib_ids = [x for x in lib_str.split(',') if x] if lib_str else []
    ignored = [x.emby_id for x in db.query(IgnoredItem.emby_id).filter(IgnoredItem.mode == mode).all()]
    q = db.query(MediaItem)
    if ignored:
        q = q.filter(~MediaItem.emby_id.in_(ignored))
    if lib_ids:
        q = q.filter(MediaItem.library_id.in_(lib_ids))

    grouped = []
    if mode == "av":
        rows = q.all(); grp = {}
        for r in rows:
            m = RE_AV.search(r.name) or RE_AV.search(r.path)
            if m:
                key = (m.group(1) + "-" + m.group(2)).upper()
                grp.setdefault(key, []).append(r)
        grouped = [{"title": k, "items": v} for k, v in grp.items() if len(v) > 1]
    elif mode == "size":
        sub_q = db.query(MediaItem.size).filter(MediaItem.size > 0)
        if ignored:
            sub_q = sub_q.filter(~MediaItem.emby_id.in_(ignored))
        if lib_ids:
            sub_q = sub_q.filter(MediaItem.library_id.in_(lib_ids))
        sub = sub_q.group_by(MediaItem.size).having(func.count(MediaItem.id) > 1)
        rows = q.filter(MediaItem.size.in_(sub)).all(); grp = {}
        for r in rows:
            grp.setdefault(r.size, []).append(r)
        grouped = [{"title": f"{k/1e6:.1f} MB", "items": v} for k, v in grp.items()]
    elif mode == "duration":
        duration_scope = _normalize_duration_scope(duration_scope)
        duration_precision = _normalize_duration_precision(duration_precision)
        ignored_group_keys = [
            x.scope_key for x in db.query(IgnoredItem.scope_key)
            .filter(IgnoredItem.mode == mode, IgnoredItem.scope_type == 'group', IgnoredItem.scope_key != '')
            .all()
        ]
        rows = _duration_candidate_items_query(db, ignored, duration_precision, lib_ids).all()
        grouped = _group_duration_duplicates(rows, ignored_group_keys, duration_scope, duration_precision)
    elif mode == "smart":
        # TMDB 查重：按 Emby 的 ProviderIds.Tmdb 分组，同一个 TMDB ID 出现多次就是重复件
        # （同一部片子在不同库里各存一份、或者同一库里留了多版本都会被归到一组）。
        # 没有 TMDB 标识的条目不参与，避免像旧版那样按名字误判。
        # 重复判定必须和取数用同一套筛选：否则「两条里忽略掉一条」或「另一条在别的库」
        # 仍会被判成重复组，页面上就出现只有单条的分组。
        sub_q = db.query(MediaItem.tmdb_id).filter(MediaItem.tmdb_id.isnot(None), MediaItem.tmdb_id != "")
        if ignored:
            sub_q = sub_q.filter(~MediaItem.emby_id.in_(ignored))
        if lib_ids:
            sub_q = sub_q.filter(MediaItem.library_id.in_(lib_ids))
        sub = sub_q.group_by(MediaItem.tmdb_id).having(func.count(MediaItem.id) > 1)
        rows = q.filter(MediaItem.tmdb_id.in_(sub)).all()
        no_tmdb = q.filter((MediaItem.tmdb_id == "") | (MediaItem.tmdb_id.is_(None))).count()
        if no_tmdb:
            logger.info(f"[DEDUPE] 有 {no_tmdb} 个媒体项没有 TMDB 标识，未参与 TMDB 查重（可在 Emby 里刷新元数据补齐）")
        grp = {}
        for r in rows:
            grp.setdefault(r.tmdb_id, []).append(r)
        grouped = []
        for tmdb_id, members in grp.items():
            title_name = next((m.name for m in members if m.name), tmdb_id)
            libs = {m.library_id for m in members if m.library_id}
            grouped.append({
                "title": f"🎬 TMDB {tmdb_id} · {title_name}",
                "items": members,
                "group_meta": {
                    "tmdb_id": tmdb_id,
                    "member_count": len(members),
                    "library_count": len(libs),
                    "library_ids": sorted(libs),
                },
            })
    elif mode == "tiny":
        sq = q.filter(MediaItem.size < float(param_s) * 1e6, MediaItem.size > 0)
        if float(param_d) > 0:
            sq = sq.filter(MediaItem.duration < float(param_d))
        items = sq.all()
        grouped = [{"title": "极小资源", "items": items}] if items else []
    elif mode == "noposter":
        items = q.filter(MediaItem.has_poster == False).all()
        grouped = [{"title": "封面缺失清单", "items": items}] if items else []
    else:
        return []

    for group in grouped:
        _sort_items_by_created_asc(group.get('items', []))
    _sort_grouped_by_created_asc(grouped)
    return apply_recommendations(db, mode, grouped)


def _pref(db, key, default):
    raw = get_conf(db, key)
    return raw if raw else default

def _mark(items, keep_ids, reason_keep='推荐保留', reason_del='推荐删除'):
    for item in items:
        if item.emby_id in keep_ids:
            item.recommend_action = 'keep'
            item.recommend_reason = reason_keep
        else:
            item.recommend_action = 'delete'
            item.recommend_reason = reason_del
    return items

def _score_item(item):
    return (
        1 if getattr(item, 'has_poster', False) else 0,
        getattr(item, 'resolution', 0) or 0,
        getattr(item, 'size', 0) or 0,
    )

def _pick_by_size_rule(items, rule):
    ordered = list(items)
    if rule == 'path_long':
        ordered.sort(key=lambda x: ((x.path or ''), len(x.path or '')))
        return ordered[-1], '按批量按钮规则：最长径'
    if rule == 'path_short':
        ordered.sort(key=lambda x: ((x.path or ''), len(x.path or '')))
        return ordered[0], '按批量按钮规则：最短径'
    if rule == 'name_long':
        ordered.sort(key=lambda x: ((x.name or ''), len(x.name or '')))
        return ordered[-1], '按批量按钮规则：最长名'
    if rule == 'name_short':
        ordered.sort(key=lambda x: ((x.name or ''), len(x.name or '')))
        return ordered[0], '按批量按钮规则：最短名'
    ordered.sort(key=lambda x: (getattr(x, 'size', 0) or 0, _score_item(x)))
    return ordered[-1], '保留最大文件'

def _pick_by_smart_rule(items, rule):
    ordered = list(items)
    if rule == 'reso_min':
        ordered.sort(key=lambda x: ((getattr(x, 'resolution', 0) or 0), (getattr(x, 'size', 0) or 0)))
        return ordered[0], '按批量按钮规则：最低分辨率'
    ordered.sort(key=lambda x: ((getattr(x, 'resolution', 0) or 0), (getattr(x, 'size', 0) or 0)), reverse=True)
    return ordered[0], '按批量按钮规则：最高分辨率'

def apply_recommendations(db, mode, grouped):
    av_pref = _pref(db, 'pref.av.keep_priority', 'tag_uc')
    size_pref = _pref(db, 'pref.size.keep', 'path_long')
    duration_pref = _pref(db, 'pref.duration.keep', 'min')
    smart_pref = _pref(db, 'pref.smart.keep', 'reso_max')

    for group in grouped:
        items = group.get('items', [])
        if not items:
            continue
        if mode == 'av':
            tag_rule = av_pref if av_pref in {'tag_uc', 'tag_c', 'tag_raw'} else 'tag_uc'
            matched = []
            if tag_rule == 'tag_uc':
                matched = [x for x in items if getattr(x, 'tag_uc', False)]
                reason = '按批量按钮规则：选 [UC]'
            elif tag_rule == 'tag_c':
                matched = [x for x in items if getattr(x, 'tag_c', False)]
                reason = '按批量按钮规则：选 [C]'
            else:
                matched = [x for x in items if not getattr(x, 'tag_c', False) and not getattr(x, 'tag_uc', False) and not getattr(x, 'tag_u', False)]
                reason = '按批量按钮规则：选原版'
            keep = sorted(matched or items, key=lambda x: (getattr(x, 'size', 0) or 0), reverse=True)[0]
            _mark(items, {keep.emby_id}, reason, f"与推荐保留项重复：{keep.name}")
        elif mode == 'size':
            keep, reason = _pick_by_size_rule(items, size_pref)
            _mark(items, {keep.emby_id}, reason, '同大重复，建议清理其余副本')
        elif mode == 'duration':
            rule = duration_pref if duration_pref in {'min', 'max'} else 'min'
            keep = sorted(items, key=lambda x: getattr(x, 'size', 0) or 0)[0 if rule == 'min' else -1]
            reason = '按批量按钮规则：选最小文件' if rule == 'min' else '按批量按钮规则：选最大文件'
            _mark(items, {keep.emby_id}, reason, '重复候选，建议删除')
        elif mode == 'smart':
            keep, reason = _pick_by_smart_rule(items, smart_pref)
            _mark(items, {keep.emby_id}, reason, '重复候选，建议删除')
        elif mode in ('tiny', 'noposter'):
            for item in items:
                item.recommend_action = 'delete'
                item.recommend_reason = '命中清理规则'
    return grouped
