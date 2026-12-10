#lang racket/base

(require gregor
         gregor/period
         gregor/time
         net/http-easy
         racket/cmdline
         racket/file
         racket/list
         racket/port
         tasks
         threading)

(define (download-day date)
  (make-directory* (string-append "/var/local/zacks/dividend-calendar/" (~t (today) "yyyy-MM-dd")))
  (call-with-output-file* (string-append "/var/local/zacks/dividend-calendar/" (~t (today) "yyyy-MM-dd") "/"
                                        (~t date "yyyy-MM-dd") ".html")
    (λ (out)
      (with-handlers ([exn:fail?
                       (λ (error)
                         (displayln (string-append "Encountered error for " (~t date "yyyy-MM-dd")))
                         (displayln error))])
        (~> (string-append "https://www.zacks.com/data_handler/earnings_calendar/calendar_handlers.php"
                           "?calltype=eventscal&type=5&date="
                           (number->string (->posix (at-time date (time 6))))
                           "&search_trigger=0"
                           "&_=" (number->string (current-milliseconds)))
            (get _
                 #:headers (hash 'Cookie
                                 (cookie)
                                 'Referer
                                 (referer)
                                 'User-Agent
                                 (user-agent)))
            (response-body _)
            (write-bytes _ out))))
    #:exists 'replace))

(define cookie (make-parameter ""))

(define end-date (make-parameter (+days (today) (* 7 6))))

(define referer (make-parameter ""))

(define start-date (make-parameter (today)))

(define user-agent (make-parameter ""))

(command-line
 #:program "racket dividend-calendar-extract.rkt"
 #:once-each
 [("-a" "--user-agent") u
                        "User agent"
                        (user-agent u)]
 [("-c" "--cookie") c
                    "Cookie"
                    (cookie c)]
 [("-e" "--end-date") ed
                      "End date. Defaults to today + 6 weeks"
                      (end-date (iso8601->date ed))]
 [("-r" "--referer") r
                     "Referer"
                     (referer r)]
 [("-s" "--start-date") sd
                        "Start date. Defaults to today"
                        (start-date (iso8601->date sd))])

(define delay-interval 10)

(with-task-server (for-each (λ (i) (schedule-delayed-task (λ () (download-day (+days (start-date) i)))
                                                          (* i delay-interval)))
                            (range 0 (period-ref (period-between (start-date) (end-date) '(days)) 'days)))
  ; add a final task that will halt the task server
  (schedule-delayed-task
   (λ () (schedule-stop-task)) (* delay-interval (period-ref (period-between (start-date) (end-date) '(days)) 'days)))
  (run-tasks))
