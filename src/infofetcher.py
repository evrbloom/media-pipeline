import argparse
import json
import os
import re
from threading import Thread
from typing import List

from adapter.db_operator import DbOperator
from adapter.mq_manager import MqManager
from adapter.system_invoker import SystemInvoker
from modules.infos import ChannelInfo
from utils.config import BaseConfig, MessageQueue
from utils.logger import setup_logger
from utils.video_id import validate_video_id

logging = setup_logger(
    name="VideoInfoFetcher",
    log_file=os.path.join(BaseConfig.LOCAL_BASE_DIR, "logs", "fetchinfo.log"),
)


class MyAppError(Exception):
    """项目中的基类异常"""

    pass


class VideoInfoFetcher(Thread):
    def __init__(self, channel_info):
        super().__init__(name="VideoInfoFetcher-Thread")
        self.channel_info = channel_info
        self.last_error = None

    def run(self):
        """

        :return:
        """
        self.last_error = None
        try:
            # 保存上传者信息到数据库
            self.save_channel_info_to_db()
            # 获取全量视频信息
            video_info_lst: List = self.download_video_list_info()
            # 保存视频信息列表到数据库
            self.save_video_info_lst_to_db(video_info_lst)
            # 组装message，推送到视频元数据到RabbitMQ
            self.push_to_rabbitmq(video_info_lst)
        except Exception as e:
            self.last_error = e
            logging.error(f"Exception in VideoInfoFetcher: {e}")

    def save_channel_info_to_db(self):
        DbOperator.insert_channel_info(self.channel_info)
        # 创建channel本地目录
        channel_dir = os.path.join(BaseConfig.LOCAL_BASE_DIR, self.channel_info.channel)
        os.makedirs(channel_dir, exist_ok=True)

    def download_video_list_info(self):
        command = [
            "yt-dlp",
            "--flat-playlist",
            "-j",
            "--extractor-args",
            "youtube:tab=max_videos=10000",
            os.path.join(BaseConfig.BASE_URL, self.channel_info.channel_id, "videos"),
        ]
        # logging.info(f"command: {command}")
        result = SystemInvoker.system_invoke_result(command)
        if result is None or result.returncode != 0:
            logging.error(f"system invoke failed, command:{command}")
            raise MyAppError(f"system invoke failed, command:{command}")

        # 创建channel本地目录
        # channel_dir = os.path.join(BaseConfig.LOCAL_BASE_DIR, self.channel_info.channel)
        # os.makedirs(channel_dir, exist_ok=True)

        video_infos = self.parse_all_channel_data(result)
        if not video_infos:
            logging.error("parse video infos failed")
            raise MyAppError("parse video infos failed")

        return video_infos

    def parse_all_channel_data(self, result):
        videos = []
        for line in result.stdout.splitlines():
            video_data = self.load_json_data(line)
            if not video_data or video_data["_type"] != "url":
                logging.error(f"video data: {video_data} is not valid")
                return []
            videos.append(self.parse_video_details(video_data))
        return videos

    @staticmethod
    def load_json_data(data):
        try:
            video_data = json.loads(data)
            return video_data
        except (json.JSONDecodeError, TypeError) as e:
            logging.error(f"Error decoding JSON: {e}")
            return []

    def parse_video_details(self, video_data):
        # Invalid source IDs abort this batch before video writes or MQ publication.
        video_id = validate_video_id(video_data.get("id"))
        try:
            url = video_data.get("url")
            title = self.sanitize_filepath(video_data.get("title"))
            description = self.sanitize_filepath(video_data.get("description"))
            playlist_uploader = self.sanitize_filepath(video_data.get("playlist_uploader"))
            playlist_uploader_id = self.sanitize_filepath(video_data.get("playlist_uploader_id"))
            duration = video_data.get("duration")
            duration_string = video_data.get("duration_string")
            view_count = video_data.get("view_count")
            playlist = self.sanitize_filepath(video_data.get("playlist"))
            playlist_id = video_data.get("playlist_id")
            playlist_title = self.sanitize_filepath(video_data.get("playlist_title"))
            playlist_index = video_data.get("playlist_index")
            last_playlist_index = video_data.get("__last_playlist_index")

            return {
                "id": video_id,
                "url": url,
                "title": title,
                "description": description,
                "status": "fetched",
                "uploader": playlist_uploader,
                "uploader_id": playlist_uploader_id,
                "channel": self.channel_info.channel,
                "channel_id": self.channel_info.channel_id,
                "duration": duration,
                "duration_string": duration_string,
                "view_count": view_count,
                "playlist": playlist,
                "playlist_id": playlist_id,
                "playlist_title": playlist_title,
                "playlist_index": playlist_index,
                "last_playlist_index": last_playlist_index,
            }
        except Exception as e:
            logging.error(f"Error in parse video infos: {e}")
            return {}

    @staticmethod
    def save_video_info_lst_to_db(video_info_lst):
        normalized = [
            dict(video, id=validate_video_id(video.get("id"))) for video in video_info_lst
        ]
        for video in normalized:
            DbOperator.insert_video_info(video)  # in db oper need try catch

    @staticmethod
    def push_to_rabbitmq(video_info_lst):
        normalized = [
            dict(video, id=validate_video_id(video.get("id"))) for video in video_info_lst
        ]
        connection = None
        try:
            connection = MqManager.connect_rabbitmq()
            channel = connection.channel()
            MqManager.configure_channel(channel)
            for video_info in normalized:
                message = {
                    "id": video_info.get("id"),
                    "title": video_info.get("title"),
                    "download_retries": 0,
                    "translate_retries": 0,
                    "upload_retries": 0,
                }
                MqManager.push_message_to_channel(channel, MessageQueue.MQ_TO_TRANSLATE, message)
        finally:
            if connection is not None and getattr(connection, "is_open", False):
                connection.close()

    @staticmethod
    def sanitize_filepath(name_str):
        """
        去除文件名中的非法字符
        """
        if name_str is None:
            return ""
        sanitized = re.sub(r'[\/:*?"<>|\']', "", name_str)
        sanitized = sanitized.strip()
        return sanitized


def _nonempty_channel_argument(value):
    cleaned = value.strip()
    if not cleaned:
        raise argparse.ArgumentTypeError("channel input must not be blank")
    return cleaned


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Collect metadata from an explicitly selected channel."
    )
    parser.add_argument("--channel-id", required=True, type=_nonempty_channel_argument)
    parser.add_argument("--channel-name", required=True, type=_nonempty_channel_argument)
    args = parser.parse_args(argv)
    fetcher = VideoInfoFetcher(ChannelInfo(args.channel_id, args.channel_name))
    fetcher.start()
    fetcher.join()
    return 1 if fetcher.last_error is not None else 0


if __name__ == "__main__":
    raise SystemExit(main())
