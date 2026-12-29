/* Neither ; nor QUIT;
   should terminate this script. */
INSERT INTO sales VALUES (1, '上海;浦东'), -- a comment ;
                         (2, 'O''Brien'),
                         (3, NULL);
SELECT id, city FROM sales;
