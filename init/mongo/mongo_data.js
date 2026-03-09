db = db.getSiblingDB("marketplace_db_mongo");

const users = [];
for (let i = 1; i <= 50; i++) {
  users.push("user_" + String(i).padStart(3, "0"));
}

const products = [];
for (let i = 1; i <= 30; i++) {
  products.push("prod_" + String(i).padStart(3, "0"));
}

const pages = ["/home", "/products", "/cart", "/checkout", "/profile"];
const devices = ["mobile", "pc"];
const actions = ["login", "view_product", "add_to_cart", "checkout", "logout"];
const eventTypes = ["click", "view", "search", "login", "logout"];
const issueTypes = ["payment", "delivery", "account"];
const statuses = ["open", "in_progress", "resolved"];
const moderationStatuses = ["pending", "approved", "rejected"];

const reviewTexts = [];
for (let i = 1; i <= 12; i++) {
  reviewTexts.push("review_text_test_" + i);
}

const sessions = [];

for (let i = 1; i <= 150; i++) {
  const start = new Date(Date.now() - Math.random() * 1000 * 60 * 60 * 24 * 180);
  const end = new Date(start.getTime() + Math.random() * 1000 * 60 * 30);

  const pagesCount = Math.floor(Math.random() * (15 - 2 + 1)) + 2;
  const actionsCount = Math.floor(Math.random() * (10 - 3 + 1)) + 3;

  const pages_visited = [];
  for (let j = 0; j < pagesCount; j++) {
    pages_visited.push(pages[Math.floor(Math.random() * pages.length)]);
  }
  
  const middleActions = actions.filter(a => a !== "login" && a !== "logout");
  const randomMiddle = [];
  for (let j = 0; j < actionsCount - 2; j++) {
    randomMiddle.push(middleActions[Math.floor(Math.random() * middleActions.length)]);
  }
  const actionsArr = ["login", ...randomMiddle, "logout"];

  sessions.push({
    session_id: "sess_" + i,
    user_id: users[Math.floor(Math.random() * users.length)],
    start_time: start,
    end_time: end,
    pages_visited: pages_visited,
    device: devices[Math.floor(Math.random() * devices.length)],
    actions: actionsArr
  });
}


db.UserSessions.insertMany(sessions);

const events = [];

for (let i = 1; i <= 300; i++) {
  const eventType = eventTypes[Math.floor(Math.random() * eventTypes.length)];
  
  let details = null;
  if (["click", "view", "search"].includes(eventType)) {
    if (Math.random() > 0.3) {
      const prodNum = Math.floor(Math.random() * 30) + 1;
      details = { page: "/products/" + prodNum };
    } else {
      details = { page: "/home" };
    }
  }
  
  events.push({
    event_id: "evt_" + i,
    timestamp: new Date(Date.now() - Math.random() * 1000 * 60 * 60 * 24 * 180),
    event_type: eventType,
    details: details
  });
}

db.EventLogs.insertMany(events);

const tickets = [];

for (let i = 1; i <= 80; i++) {
  const created = new Date(Date.now() - Math.random() * 1000 * 60 * 60 * 24 * 180);

  tickets.push({
    ticket_id: "ticket_" + i,
    user_id: users[Math.floor(Math.random() * users.length)],
    status: statuses[Math.floor(Math.random() * statuses.length)],
    issue_type: issueTypes[Math.floor(Math.random() * issueTypes.length)],
    messages: [
      {
        sender: "user",
        message: "Помогите с заказом",
        timestamp: created
      },
      {
        sender: "support",
        message: "Мы проверяем проблему",
        timestamp: new Date(created.getTime() + 3600000)
      }
    ],
    created_at: created,
    updated_at: new Date(created.getTime() + 3600000)
  });
}

db.SupportTickets.insertMany(tickets);

const recs = [];

for (let i = 0; i < users.length; i++) {
  recs.push({
    user_id: users[i],
    recommended_products: [
      products[Math.floor(Math.random() * products.length)],
      products[Math.floor(Math.random() * products.length)]
    ],
    last_updated: new Date(Date.now() - Math.random() * 1000 * 60 * 60 * 24 * 180)
  });
}

db.UserRecommendations.insertMany(recs);

const reviews = [];

for (let i = 1; i <= 100; i++) {
  const flags = [];

  if (Math.random() > 0.6) {
    flags.push("contains_images");
  }
  if (Math.random() > 0.7) {
    flags.push("contains_videos");
  }
  
  const purchaseRand = Math.random();
  if (purchaseRand > 0.7) {
    flags.push("purchased");
  } else if (purchaseRand < 0.15) {
    flags.push("return");
  }
  
  reviews.push({
    review_id: "rev_" + i,
    user_id: users[Math.floor(Math.random() * users.length)],
    product_id: products[Math.floor(Math.random() * products.length)],
    review_text: reviewTexts[Math.floor(Math.random() * reviewTexts.length)],
    rating: Math.floor(Math.random() * 5) + 1,
    moderation_status: moderationStatuses[Math.floor(Math.random() * moderationStatuses.length)],
    flags: flags,
    submitted_at: new Date(Date.now() - Math.random() * 1000 * 60 * 60 * 24 * 180)
  });
}

db.ModerationQueue.insertMany(reviews);