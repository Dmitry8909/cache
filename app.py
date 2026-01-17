import time
import uuid
import json
from datetime import datetime
from flask import Flask, request, jsonify, Response, g
from sqlalchemy import create_engine, text, Column, String, Date, Text, DateTime, select
from sqlalchemy.orm import sessionmaker, declarative_base
from sqlalchemy.pool import QueuePool
import os
import logging
from logging import StreamHandler
import sys
import bcrypt
import redis
import os
import json

app = Flask(__name__)

if app.logger.handlers:
    app.logger.handlers.clear()

formatter = logging.Formatter('%(asctime)s %(levelname)s: %(message)s')
handler = StreamHandler(sys.stdout)
handler.setFormatter(formatter)
app.logger.addHandler(handler)
app.logger.setLevel(logging.INFO)
logger = app.logger

redis_client = None
redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

try:
    redis_client = redis.from_url(redis_url, decode_responses=True)
    redis_client.ping()
    app.logger.info("Подключено к Redis")
except Exception as e:
    app.logger.warning(f"Redis недоступен: {e}. Кэширование отключено.")

Base = declarative_base()

class User(Base):
    __tablename__ = 'users'
    id = Column(String, primary_key=True)
    first_name = Column(String)
    second_name = Column(String)
    birthdate = Column(Date)
    biography = Column(Text)
    city = Column(String)
    password = Column(String)

class Post(Base):
    __tablename__ = 'posts'
    id = Column(String, primary_key=True)
    author_user_id = Column(String)
    text = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)

class Friend(Base):
    __tablename__ = 'friends'
    user_id = Column(String, primary_key=True)
    friend_id = Column(String, primary_key=True)

class DialogMessage(Base):
    __tablename__ = 'dialog_messages'
    from_user = Column(String, primary_key=True)
    to_user = Column(String, primary_key=True)
    text = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)

class Session(Base):
    __tablename__ = 'sessions'
    token = Column(String, primary_key=True)
    user_id = Column(String)
    created_at = Column(DateTime, default=datetime.utcnow)

class ReplicationRoutingDataSource:
    def __init__(self):
        self.master_url = os.environ.get("DATABASE_URL_MASTER")
        self.slave_url = os.environ.get("DATABASE_URL_SLAVE") or self.master_url

        if not self.master_url:
            raise RuntimeError("DATABASE_URL_MASTER обязательна")

        self.master_engine = create_engine(
            self.master_url,
            poolclass=QueuePool,
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,
            echo=False
        )
        self.slave_engine = create_engine(
            self.slave_url,
            poolclass=QueuePool,
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,
            echo=False
        )
        self.SessionMaster = sessionmaker(bind=self.master_engine)
        self.SessionSlave = sessionmaker(bind=self.slave_engine)

    def get_session(self, for_writing=False):
        return self.SessionMaster() if for_writing else self.SessionSlave()

    def dispose(self):
        self.master_engine.dispose()
        self.slave_engine.dispose()

db_source = ReplicationRoutingDataSource()

def read_db(f):
    def wrapper(*args, **kwargs):
        session = db_source.get_session(for_writing=False)
        g.db_session = session
        try:
            return f(*args, **kwargs)
        except Exception as e:
            logger.error(f"Ошибка при чтении: {e}")
            return '', 500
        finally:
            session.close()
    wrapper.__name__ = f.__name__
    return wrapper

def write_db(f):
    def wrapper(*args, **kwargs):
        session = db_source.get_session(for_writing=True)
        g.db_session = session
        try:
            result = f(*args, **kwargs)
            session.commit()
            return result
        except Exception as e:
            session.rollback()
            logger.error(f"Ошибка при записи: {e}")
            return '', 500
        finally:
            session.close()
    wrapper.__name__ = f.__name__
    return wrapper

def _populate_feed_cache(user_id):
    try:
        friend_ids = g.db_session.query(Friend.friend_id).filter(Friend.user_id == user_id).subquery()
        posts = g.db_session.query(Post).filter(Post.author_user_id.in_(friend_ids)) \
            .order_by(Post.created_at.desc()).limit(1000).all()

        feed_key = f"feed:{user_id}"
        pipeline = redis_client.pipeline()

        for post in posts:
            post_data = json.dumps({
                'id': post.id,
                'author_user_id': post.author_user_id,
                'text': post.text,
                'created_at': post.created_at.isoformat()
            })
            pipeline.rpush(feed_key, post_data)

        pipeline.ltrim(feed_key, -1000, -1)
        pipeline.execute()
        app.logger.info(f"Кэш ленты для {user_id} заполнен: {len(posts)} постов")
    except Exception as e:
        app.logger.error(f"Ошибка заполнения кэша: {e}")

@app.route('/healthz', methods=['GET'])
def health_check():
    try:
        master_session = db_source.SessionMaster()
        master_session.execute(text("SELECT 1"))
        master_session.close()

        slave_session = db_source.SessionSlave()
        slave_session.execute(text("SELECT 1"))
        slave_session.close()

        user_count = db_source.SessionSlave().query(User).limit(1).count()

        return jsonify({
            "status": "healthy",
            "master": "reachable",
            "slave": "reachable",
            "sample_user_count": user_count
        }), 200

    except Exception as e:
        logger.error(f"Health check failed: {e}")
        return jsonify({"status": "unhealthy", "error": str(e)}), 500

def init_db():
    try:
        Base.metadata.create_all(db_source.master_engine)
        logger.info("Таблицы успешно созданы")
    except Exception as e:
        logger.error(f"Ошибка при создании таблиц: {e}")
        raise

@app.before_request
def log_request_info():
    g.start_time = time.time()
    logger.info(f"{request.method} {request.full_path or request.path} | IP: {request.remote_addr}")

@app.after_request
def log_response_info(response):
    duration = round((time.time() - g.start_time) * 1000, 2)
    logger.info(f"{response.status_code} | {duration}ms")
    return response

@app.route('/login', methods=['POST'])
@read_db
def login():
    data = request.get_json()
    user_id = data.get('id')
    password = data.get('password')

    if not user_id or not password:
        return '', 400

    user = g.db_session.query(User).filter(User.id == user_id).first()
    if not user:
        return '', 404

    if not bcrypt.checkpw(password.encode('utf-8'), user.password.encode('utf-8')):
        return '', 400

    token = str(uuid.uuid4())
    session_write = db_source.SessionMaster()
    try:
        new_session = Session(token=token, user_id=user_id)
        session_write.add(new_session)
        session_write.commit()
        return jsonify({"token": token}), 200
    except Exception as e:
        session_write.rollback()
        logger.error(f"Ошибка при создании сессии: {e}")
        return '', 500
    finally:
        session_write.close()

@app.route('/user/register', methods=['POST'])
@write_db
def register():
    data = request.get_json()
    required = ['first_name', 'second_name', 'birthdate', 'biography', 'city', 'password']
    if not data or not all(k in data for k in required):
        return '', 400

    user_id = str(uuid.uuid4())
    hashed_password = bcrypt.hashpw(data['password'].encode('utf-8'), bcrypt.gensalt()).decode('utf-8')

    user = User(
        id=user_id,
        first_name=data['first_name'],
        second_name=data['second_name'],
        birthdate=data['birthdate'],
        biography=data['biography'],
        city=data['city'],
        password=hashed_password
    )
    g.db_session.add(user)
    return jsonify({"user_id": user_id}), 200

@app.route('/user/get/<user_id>', methods=['GET'])
@read_db
def get_user(user_id):
    user = g.db_session.query(User).filter(User.id == user_id).first()
    if not user:
        return '', 404

    return jsonify({
        'id': user.id,
        'first_name': user.first_name,
        'second_name': user.second_name,
        'birthdate': user.birthdate.isoformat() if user.birthdate else None,
        'city': user.city,
        'biography': user.biography
    }), 200

@app.route('/user/search', methods=['GET'])
@read_db
def search_users():
    first_name = request.args.get('first_name', '').strip()
    last_name = request.args.get('last_name', '').strip()

    logger.info(f"🔍 Поиск: first_name='{first_name}', last_name='{last_name}'")

    if not first_name:
        logger.warning("first_name пустой")
        return '', 400
    if not last_name:
        logger.warning("last_name пустой")
        return '', 400

    try:
        users = g.db_session.query(User).filter(
            User.first_name.ilike(f'%{first_name}%'),
            User.second_name.ilike(f'%{last_name}%')
        ).limit(10).offset(0).all()

        return jsonify([{
            'id': u.id,
            'first_name': u.first_name,
            'second_name': u.second_name,
            'birthdate': u.birthdate.isoformat() if u.birthdate else None,
            'city': u.city
        } for u in users]), 200
    except Exception as e:
        logger.error(f"Ошибка поиска: {e}")
        return '', 500

@app.route('/friend/set/<friend_id>', methods=['PUT'])
@write_db
def add_friend(friend_id):
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    current_user_id = session.user_id

    existing = g.db_session.query(Friend).filter(
        Friend.user_id == current_user_id,
        Friend.friend_id == friend_id
    ).first()
    if existing:
        return '', 409

    new_friend = Friend(user_id=current_user_id, friend_id=friend_id)
    g.db_session.add(new_friend)
    if redis_client:
        redis_client.delete(f"feed:{current_user_id}")

    return '', 200


@app.route('/friend/delete/<friend_id>', methods=['PUT'])
@write_db
def delete_friend(friend_id):
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    current_user_id = session.user_id

    g.db_session.query(Friend).filter(
        Friend.user_id == current_user_id,
        Friend.friend_id == friend_id
    ).delete()

    if redis_client:
        redis_client.delete(f"feed:{current_user_id}")

    return '', 200

@app.route('/post/create', methods=['POST'])
@write_db
def create_post():
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    author_user_id = session.user_id

    data = request.get_json()
    if not data or 'text' not in data:
        return '', 400
    text = data['text']

    post_id = str(uuid.uuid4())
    created_at = datetime.utcnow()

    post = Post(id=post_id, author_user_id=author_user_id, text=text, created_at=created_at)
    g.db_session.add(post)
    g.db_session.commit()

    if redis_client:
        try:
            friend_of_query = g.db_session.query(Friend.user_id).filter(Friend.friend_id == author_user_id)
            friend_of_users = [row[0] for row in friend_of_query.all()]

            post_data = json.dumps({
                'id': post_id,
                'author_user_id': author_user_id,
                'text': text,
                'created_at': created_at.isoformat()
            })

            for friend_user_id in friend_of_users:
                feed_key = f"feed:{friend_user_id}"
                redis_client.lpush(feed_key, post_data)  # добавляем в начало
                redis_client.ltrim(feed_key, 0, 999)     # оставляем только 1000

            app.logger.info(f"Пост {post_id} добавлен в ленты {len(friend_of_users)} пользователей")
        except Exception as e:
            app.logger.warning(f"Не удалось обновить кэш: {e}")

    return Response(post_id, mimetype='text/plain'), 200

@app.route('/post/update', methods=['PUT'])
@write_db
def update_post():
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    current_user_id = session.user_id

    data = request.get_json()
    if not data or 'id' not in data or 'text' not in data:
        return '', 400
    post_id = data['id']
    new_text = data['text']

    post = g.db_session.query(Post).filter(
        Post.id == post_id,
        Post.author_user_id == current_user_id
    ).first()
    if not post:
        return '', 404
    post.text = new_text
    return '', 200

@app.route('/post/delete/<post_id>', methods=['PUT'])
@write_db
def delete_post(post_id):
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    current_user_id = session.user_id

    deleted = g.db_session.query(Post).filter(
        Post.id == post_id,
        Post.author_user_id == current_user_id
    ).delete()
    if deleted == 0:
        return '', 404
    return '', 200

@app.route('/post/get/<post_id>', methods=['GET'])
@read_db
def get_post(post_id):
    post = g.db_session.query(Post).filter(Post.id == post_id).first()
    if not post:
        return '', 404
    return jsonify({
        'id': post.id,
        'text': post.text,
        'author_user_id': post.author_user_id
    }), 200

@app.route('/post/feed', methods=['GET'])
@read_db
def post_feed():
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    user_id = session.user_id

    limit = min(int(request.args.get('limit', 10)), 100)
    offset = int(request.args.get('offset', 0))

    app.logger.info(f"Запрос ленты: user_id={user_id}, offset={offset}, limit={limit}")

    if redis_client:
        feed_key = f"feed:{user_id}"
        try:
            cached_posts = redis_client.lrange(feed_key, 0, 999)
            if cached_posts:
                app.logger.info(f"Кэш hit: найдено {len(cached_posts)} постов в Redis для user_id={user_id}")
                posts = [json.loads(p) for p in cached_posts[offset:offset + limit]]
                return jsonify(posts), 200
            else:
                app.logger.info(f"Кэш miss: кэш пуст для user_id={user_id}. Заполняем из БД...")
                _populate_feed_cache(user_id)
                cached_posts = redis_client.lrange(feed_key, 0, 999)
                posts = [json.loads(p) for p in cached_posts[offset:offset + limit]]
                return jsonify(posts), 200
        except Exception as e:
            app.logger.warning(f"Ошибка Redis: {e}, fallback на БД")

    app.logger.info(f"Fallback: чтение из БД (Redis недоступен или отключён) для user_id={user_id}")
    try:
        friend_ids = g.db_session.query(Friend.friend_id).filter(Friend.user_id == user_id).subquery()
        posts = g.db_session.query(Post).filter(Post.author_user_id.in_(friend_ids)) \
            .order_by(Post.created_at.desc()).limit(1000).all()

        result = [{
            'id': p.id,
            'text': p.text,
            'author_user_id': p.author_user_id,
            'created_at': p.created_at.isoformat()
        } for p in posts]

        return jsonify(result[offset:offset + limit]), 200
    except Exception as e:
        app.logger.error(f"Ошибка при чтении из БД: {e}")
        return '', 500

@app.route('/dialog/<to_user>/send', methods=['POST'])
@write_db
def send_message(to_user):
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    from_user = session.user_id

    data = request.get_json()
    if not data or 'text' not in data:
        return '', 400
    text = data['text']

    msg = DialogMessage(from_user=from_user, to_user=to_user, text=text)
    g.db_session.add(msg)
    return '', 200

@app.route('/dialog/<other_user>/list', methods=['GET'])
@read_db
def get_dialog(other_user):
    token = request.headers.get('Authorization')
    if not token or not token.startswith('Bearer '):
        return '', 401
    token = token.split(' ')[1]

    session = g.db_session.query(Session).filter(Session.token == token).first()
    if not session:
        return '', 401
    current_user_id = session.user_id

    messages = g.db_session.query(DialogMessage).filter(
        ((DialogMessage.from_user == current_user_id) & (DialogMessage.to_user == other_user)) |
        ((DialogMessage.from_user == other_user) & (DialogMessage.to_user == current_user_id))
    ).order_by(DialogMessage.created_at).all()

    return jsonify([{
        'from_user': m.from_user,
        'to_user': m.to_user,
        'text': m.text,
        'created_at': m.created_at.isoformat()
    } for m in messages]), 200

if __name__ == '__main__':
    init_db()
    app.run(host='0.0.0.0', port=8000, debug=False)
