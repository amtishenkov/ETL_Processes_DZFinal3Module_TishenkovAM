# ETL_Processes_DZFinal3Module_TishenkovAM
Тишенков А.М. Итоговое задание по модулю 3

./init/mongo/init_mongo.js - файл инициализации для создания 5 коллекций в MongoDB
./init/mongo/mongo_data.js - файл для наполнения коллекций MongoDB

./init/postgres/init_postgres.sql - файл инициализации для Postres

В MongoDB существуют 5 коллекций:
1) UserSessions, сессии пользователей:
	session_id — уникальный идентификатор сессии;
	user_id — идентификатор пользователя;
	start_time — время начала сессии;
	end_time — время завершения сессии;
	pages_visited — массив посещённых страниц;
	device — информация об устройстве;
	actions — массив действий пользователя.
2) EventLogs, логи событий:
	event_id — уникальный идентификатор события;
	timestamp — время события;
	event_type — тип события;
	details — подробности.
3) SupportTickets, обращения в поддержку:
	ticket_id — уникальный идентификатор тикета;
	user_id — идентификатор пользователя;
	status — статус тикета;
	issue_type — тип проблемы;
	messages — массив сообщений;
	created_at — время создания тикета;
	updated_at — время последнего обновления.
4) UserRecommendations, рекомендации пользователям:
	user_id — идентификатор пользователя;
	recommended_products — массив рекомендованных товаров;
	last_updated — время последнего обновления рекомендаций.
5) ModerationQueue, очередь модерации отзывов:
	review_id — идентификатор отзыва;
	user_id — идентификатор пользователя;
	product_id — идентификатор товара;
	review_text — текст отзыва;
	rating — оценка;
	moderation_status — статус модерации;
	flags — массив флагов;
	submitted_at — время, когда был оставлен отзыв.

В PostgreSQL созданы 9 таблиц:
5 основных:
1) usersessions;
2) eventlogs;
3) supporttickets;
4) userrecommendations;
5) moderationqueue;
4 дочерних:
6-7) Дочерние к usersessions:
	6) usersessions_pages_visited;
	7) usersessions_actions;
8) Дочерняя к eventlogs:
	8) eventlogs_details;
9) Дочерняя к moderationqueue:
	9) moderationqueue_flags.

Дочерние таблицы созданы для раскрытия массивов для упрощение дальнейшей аналитики.
Для исключения повторений в дочерних таблицах, при создании таблиц использованы ограничения на унакльность по нескольким полям таблиц.

./airflow/dags/from_mongo_to_postgres.py - DAG для репликации данных из MongoDB в PostgreSQL

Репликации всех коллекций происходит в одном DAG.
Для исключения дубликатов использован метод UPSERT. При повторном запуске существующие записи игнорируются, а новые добавляются.
Массивы pages_visited, actions, details, flags в DAG раскрываются и реплицируются в специальные таблицы. 
Остальные поля реплицируются в поля таблиц PostgreSQL с такими же названиями, как у исходных коллекций.

На скриншотах приведены:
Success_1.png - успешное исполнение DAG;
Success_2.png - после успешной репликации данных, с количеством строк в таблицах PostgreSQL;
Success_3.png - после повторного запуска DAG количество строк в таблицах не изменилось, так как новых данных нет. 
