db = db.getSiblingDB('marketplace_db_mongo');

db.createCollection('UserSessions');
db.createCollection('EventLogs');
db.createCollection('SupportTickets');
db.createCollection('UserRecommendations');
db.createCollection('ModerationQueue');

db.UserSessions.createIndex({ user_id: 1 });
db.UserSessions.createIndex({ start_time: -1 });
db.EventLogs.createIndex({ timestamp: -1 });
db.EventLogs.createIndex({ event_type: 1 });
db.SupportTickets.createIndex({ user_id: 1 });
db.SupportTickets.createIndex({ status: 1 });
db.UserRecommendations.createIndex({ user_id: 1 });
db.UserRecommendations.createIndex({ last_updated: -1 });
db.ModerationQueue.createIndex({ product_id: 1 });
db.ModerationQueue.createIndex({ moderation_status: 1 });
db.ModerationQueue.createIndex({ submitted_at: -1 });