SET client_encoding = 'UTF8';

CREATE TABLE IF NOT EXISTS usersessions (
    session_id VARCHAR(100) PRIMARY KEY,
    user_id VARCHAR(100) NOT NULL,      
    start_time TIMESTAMPTZ NOT NULL,    
    end_time TIMESTAMPTZ,              
    device VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS usersessions_pages_visited (
    session_id VARCHAR(100) REFERENCES usersessions(session_id) ON DELETE CASCADE,
    page VARCHAR(200) NOT NULL,
	id SERIAL PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS usersessions_actions (
    session_id VARCHAR(100) REFERENCES usersessions(session_id) ON DELETE CASCADE,
    action VARCHAR(50) NOT NULL,
	id SERIAL PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS eventlogs (
    event_id VARCHAR(100) PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,   
    event_type VARCHAR(50) NOT NULL
);

CREATE TABLE IF NOT EXISTS eventlogs_details (
    event_id VARCHAR(100) REFERENCES eventlogs(event_id) ON DELETE CASCADE,
    page VARCHAR(200) NOT NULL,
    product_id varchar (100),
	id SERIAL PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS supporttickets (
    ticket_id VARCHAR(100) PRIMARY KEY,           
    user_id VARCHAR(100) NOT NULL,                
    status VARCHAR(20) NOT NULL DEFAULT 'open',   
    issue_type VARCHAR(50),                       
    messages JSONB,                               
    created_at TIMESTAMPTZ NOT NULL,              
    updated_at TIMESTAMPTZ NOT NULL               
);

CREATE TABLE IF NOT EXISTS userrecommendations (
    user_id VARCHAR(100) PRIMARY KEY,    
    recommended_products TEXT[] NOT NULL,
    last_updated TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS moderationqueue (
    review_id VARCHAR(100) PRIMARY KEY,         
    user_id VARCHAR(100) NOT NULL,              
    product_id VARCHAR(100) NOT NULL,           
    review_text TEXT NOT NULL,                  
    rating INTEGER CHECK (rating >= 1 AND rating <= 5),
    moderation_status VARCHAR(20) NOT NULL DEFAULT 'pending', 
    submitted_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS moderationqueue_flags (
	review_id VARCHAR(100) REFERENCES moderationqueue(review_id) ON DELETE CASCADE,
	flag VARCHAR(50),
	id SERIAL PRIMARY KEY
);

CREATE INDEX IF NOT EXISTS index_usersessions_user_id ON usersessions(user_id);
CREATE INDEX IF NOT EXISTS index_usersessions_start_time ON usersessions(start_time DESC);
CREATE INDEX IF NOT EXISTS index_pages_visited_session_id ON usersessions_pages_visited(session_id);
CREATE INDEX IF NOT EXISTS index_actions_session_id ON usersessions_actions(session_id);
CREATE INDEX IF NOT EXISTS index_actions_action ON usersessions_actions(action);
CREATE INDEX IF NOT EXISTS index_pages_visited_page ON usersessions_pages_visited(page);
CREATE INDEX IF NOT EXISTS index_eventlogs_timestamp ON eventlogs(timestamp DESC);
CREATE INDEX IF NOT EXISTS index_eventlogs_type ON eventlogs(event_type);
CREATE INDEX IF NOT EXISTS index_eventlogs_details_page ON eventlogs_details(page);
CREATE INDEX IF NOT EXISTS index_eventlogs_details_product_id ON eventlogs_details(product_id);
CREATE INDEX IF NOT EXISTS index_supporttickets_user_id ON supporttickets(user_id);
CREATE INDEX IF NOT EXISTS index_supporttickets_status ON supporttickets(status);
CREATE INDEX IF NOT EXISTS index_userrecommendations_last_updated ON userrecommendations(last_updated DESC);
CREATE INDEX IF NOT EXISTS index_moderationqueue_product_id ON moderationqueue(product_id);
CREATE INDEX IF NOT EXISTS index_moderationqueue_moderation_status ON moderationqueue(moderation_status);
CREATE INDEX IF NOT EXISTS index_moderationqueue_submitted_at ON moderationqueue(submitted_at DESC);
CREATE INDEX IF NOT EXISTS index_moderationqueue_flags_flags ON moderationqueue_flags(flag);
CREATE UNIQUE INDEX IF NOT EXISTS uniq_usersessions_pages_visited ON usersessions_pages_visited(session_id, page);
CREATE UNIQUE INDEX IF NOT EXISTS uniq_usersessions_actions ON usersessions_actions(session_id, action);
CREATE UNIQUE INDEX IF NOT EXISTS uniq_eventlogs_details ON eventlogs_details(event_id, page, product_id);
CREATE UNIQUE INDEX IF NOT EXISTS uniq_moderationqueue_flags ON moderationqueue_flags(review_id, flag);