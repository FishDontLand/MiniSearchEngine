$(document).ready(function () {
    var searchContainer = $("#search-container");
    var searchBarContainer = $("#search-bar-container");
    var searchInput = $("#search-input");
    var searchButton = $("#search-button");
    var searchResults = $("#search-results");
    var backToTop = $("#back-to-top");
    var startRow = 1;
    var currentProtocol = window.location.protocol;

    function isScrolledToBottom() {
        var documentHeight = $(document).height();
        var windowHeight = $(window).height();
        var scrollTop = $(window).scrollTop();
        return scrollTop + windowHeight >= documentHeight;
    }

    function truncateString(str, maxLength) {
        if (str.length > maxLength) {
            return str.substring(0, maxLength) + '...';
        } else {
            return str;
        }
    }

    function formatUrl(url) {
        const urlObj = new URL(url);
        const protocolDomainPort = `${urlObj.protocol}//${urlObj.host}`;
        const pathSegments = urlObj.pathname.split('/').filter(segment => segment !== '');
        if (pathSegments.length) {
            return `${protocolDomainPort} › ${pathSegments.join(' › ')}`;
        }
        return protocolDomainPort;

    }

    function updateSearchContainerPosition() {
        if (searchResults.children().length === 0) {
            var windowHeight = $(window).height();
            var topPosition = Math.max(Math.min(windowHeight - 500, 350), 100);
            searchContainer.css("top", topPosition + "px");
        }
    }

    function updateSearchResultsPosition() {
        var windowWidth = $(window).width();
        if (windowWidth < 925) {
            searchResults.css('left', Math.max(30, windowWidth - 730) + "px");
        } else {
            searchResults.css('left', 195 + "px")
        }
    }

    function handleFocusBlur() {
        searchInput.add(searchButton).toggleClass("focused-search-bar-container");
    }

    function removeHtmlTags(inputString) {
        var htmlTagsRegex = /<\/?[^>]+(>|$)/g;
        var result = inputString.replace(htmlTagsRegex, '');
        return result;
    }

    function displaySearchResults(startRow, results) {
        if (startRow === 1) {
            searchResults.empty();
            $('html, body').animate({ scrollTop: 0 }, 'slow');
        }

        results.forEach(function (result) {
            const url = result.url;
            const text = result.text;
            const score = result.score.split(" ")[0].slice(0, 11);;
            const title = result.title ? result.title : result.url;

            const resultDiv = $("<div>").addClass("search-result");
            const domainElement = $("<a>").attr("href", url).text(truncateString(formatUrl(url), 60)).addClass("search-result-domain")
            const urlElement = $("<a>").attr("href", url).text(`${truncateString(removeHtmlTags(title), 50)} - ${score}`).addClass("search-result-title");
            const summaryElement = $("<p>").text(truncateString(text, 175)).addClass("search-result-summary");

            resultDiv.append(domainElement, urlElement, summaryElement);
            searchResults.append(resultDiv);
            setTimeout(null, 1);
        });
    }

    function updateSearchContainerLayout() {
        if (searchResults.children().length !== 0) {
            searchContainer.css({
                'flex-direction': 'row',
                'border-bottom': '0.5px solid #545454',
                'padding': '10px 0 10px 0',
                'top': '0',
            });

            searchBarContainer.css({
                'padding-right': '50px',
            })

            $("#west-coast-search-logo").css({
                'margin-bottom': '0px',
            })

        } else {
            searchContainer.css({
                'flex-direction': 'column',
                'border-bottom': '',
                'padding': '',
                'top': '',
            });

            searchBarContainer.css({
                'padding-left': '0px',
            })

            $("#west-coast-search-logo").css({
                'margin-bottom': '20px',
            })
        }
    }

    function searchRequest(sr) {
        if (sr < 0) {
            return;
        }
        var searchTerm = searchInput.val().trim();
        var encodedSearchTerm = encodeURIComponent(searchTerm);
        const newUrl = `${currentProtocol}/search?query=${encodedSearchTerm}&start=${sr}&end=${sr + 14}`
        if (searchTerm !== '') {
            $.ajax({
                url: newUrl,
                method: 'GET',
                success: function (data) {
                    // console.log('GET request successful:\n' + data);
                    const lines = data.trim().split(/\r?\n/);
                    // console.log(lines.length);
                    let ifSpellCheck = lines.length % 5 === 1;
                    if (ifSpellCheck && sr === 1) {
                        let recommendation = lines[0].split(",");
                        let alertMsg = "Did you mean:\n\n";
                        for (let index = 0; index < recommendation.length; index += 2) {
                            alertMsg += ("Original Term: " + recommendation[index] + "  ->  Suggestion: " + recommendation[index+1] ).trim() + "\n"; 
                        }
                        alertMsg += "\n";
                        alertMsg += "Press OK to continue.";
                        alert(alertMsg);
                    }
                    let result = [];
                    for (let index = ifSpellCheck % 5; index < lines.length - 4; index += 5) {
                        result.push({
                            url: lines[index + 1],
                            title: lines[index + 3],
                            text: lines[index + 4],
                            score: lines[index + 2],
                        })
                    }
                    displaySearchResults(sr, result);
                    updateSearchContainerLayout();
                    updateSearchContainerPosition();
                    updateSearchResultsPosition();
                },
                error: function (error) {
                    if (startRow === 1) {
                        alert('No result found.\nPlease revise your query.');
                    } else {
                        alert('You have reached the bottom.');
                    }
                    startRow = -1;
                    console.error('Error in GET request:', error);
                }
            });
        }
    }

    function handleButtonClick() {
        startRow = 1;
        searchRequest(startRow);
        if (searchButton.is(':focus')) {
            searchButton.blur();
        }
        if (searchInput.is(':focus')) {
            searchInput.blur();
        }
    }

    function debounce(func, wait) {
        var timeout;
        return function () {
            var context = this;
            var args = arguments;
            clearTimeout(timeout);
            timeout = setTimeout(function () {
                func.apply(context, args);
            }, wait);
        };
    }

    searchInput.on("focus blur", handleFocusBlur);
    searchButton.on("focus blur", handleFocusBlur);
    searchButton.on("click", handleButtonClick);
    searchInput.on('keydown', function (event) {
        if (event.keyCode === 13) {
            handleButtonClick();
        }
    });
    updateSearchContainerLayout();
    updateSearchContainerPosition();
    updateSearchResultsPosition();

    $(window).resize(updateSearchContainerPosition);
    $(window).resize(updateSearchResultsPosition);
    $(window).scroll(debounce(function () {
        // If scrolled to the bottom, trigger the AJAX call
        if (isScrolledToBottom()) {
            startRow += 15;
            searchRequest(startRow);
        }
    }, 1000));

    $(window).scroll(function () {
        if ($(this).scrollTop() > 100) {
            backToTop.fadeIn();
        } else {
            backToTop.fadeOut();
        }
    });

    // Scroll to the top when the button is clicked
    backToTop.click(function () {
        $('html, body').animate({ scrollTop: 0 }, 'slow');
    });
});